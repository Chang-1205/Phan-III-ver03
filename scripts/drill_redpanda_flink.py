"""Diễn tập Redpanda + Flink THẬT, không cần Alpaca hay giờ giao dịch: đọc/ghi topic, checkpoint, phục hồi, offset.

    python scripts/drill_redpanda_flink.py            # cần: docker compose up -d, JAR connector (setup_flink.py --check đạt)
    python scripts/drill_redpanda_flink.py --keep     # giữ topic và thư mục tạm để điều tra

Kịch bản (dùng topic riêng drill.raw.<id>/drill.agg.<id>, thư mục tạm riêng; KHÔNG đụng dữ liệu thật):
  1. Tạo topic, chạy `flink_job --fresh` (nguồn tin: topic raw của lần diễn tập).
  2. Gửi pha 1 (3 cửa sổ + nửa đầu cửa sổ thứ 4) cho 5 mã, chỉ tính giao dịch được Redpanda XÁC NHẬN.
  3. Chờ có checkpoint mới, rồi KILL cả cây tiến trình Flink (giả lập sự cố).
  4. Gửi pha 2 (nửa sau cửa sổ 4 và 2 cửa sổ nữa) KHI Flink đang tắt.
  5. Chạy lại Flink (không --fresh): phải ghi "restored_from"; Flink đọc tiếp từ offset trong checkpoint.
  6. Gửi giao dịch "đẩy watermark" để đóng mọi cửa sổ, đọc topic agg, đối chiếu từng cửa sổ với đáp án Python
     (`windowing.aggregate` trên đúng các giao dịch đã được xác nhận): thiếu, sai trường, lặp bản ghi.
ĐẠT khi: Flink khôi phục từ checkpoint, không thiếu cửa sổ nào, mọi trường khớp, bản ghi lặp (nếu có, do at-least-once) giống hệt nhau
VÀ không có message bất thường nào ngoài tập kỳ vọng (cửa sổ lạ, mã lạ, lệch biên, sai OHLC/nguồn gốc, JSON hỏng).
Thoát mã 1 nếu không đạt. Mất vài phút; log Flink ghi ở thư mục tạm (in đường dẫn khi lỗi).
"""
from __future__ import annotations

import argparse
import itertools
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

SYMBOLS = ["AAPL", "MSFT", "NVDA", "TSLA", "AMZN"]
WINDOW_S = 60
TRADES_PER_WINDOW = 6          # mỗi mã, mỗi cửa sổ; nửa trước < 30 giây, nửa sau >= 30 giây


def window_start_ms(now_ms: int, minutes_back: int = 15) -> int:
    return ((now_ms // 60_000) - minutes_back) * 60_000


def build_trades(base_ms: int, windows: int = 6) -> list[dict]:
    """Giao dịch xác định (không ngẫu nhiên) cho `windows` cửa sổ, sắp theo thời gian sự kiện; có cặp trùng event_ms."""
    trades: list[dict] = []
    tid = {s: 1000 * (i + 1) for i, s in enumerate(SYMBOLS)}
    for w in range(windows):
        for k in range(TRADES_PER_WINDOW):
            for i, sym in enumerate(SYMBOLS):
                offset_ms = w * WINDOW_S * 1000 + k * 9_000 + (i * 7)        # k*9s: 0,9,..45s; lệch nhỏ theo mã
                if k == TRADES_PER_WINDOW - 1:
                    offset_ms = w * WINDOW_S * 1000 + 50_000                  # giao dịch cuối: cùng event_ms với giao dịch kế
                tid[sym] += 1
                trades.append({"symbol": sym, "event_ms": base_ms + offset_ms,
                               "price": round(100 + 10 * i + w + k * 0.25 + (0.01 if k % 2 else 0), 2),
                               "size": 10 + k + i, "trade_id": tid[sym]})
                if k == TRADES_PER_WINDOW - 1:                                # giao dịch thứ hai cùng event_ms, id lớn hơn
                    tid[sym] += 1
                    trades.append({"symbol": sym, "event_ms": base_ms + offset_ms, "price": round(100 + 10 * i + w + 9.99, 2),
                                   "size": 3, "trade_id": tid[sym]})
    trades.sort(key=lambda t: (t["event_ms"], t["symbol"], t["trade_id"]))
    return trades


def split_phases(trades: list[dict], base_ms: int) -> tuple[list[dict], list[dict]]:
    """Pha 1: trước giây thứ 30 của cửa sổ thứ 4 (index 3); pha 2: phần còn lại."""
    cut = base_ms + 3 * WINDOW_S * 1000 + 30_000
    return [t for t in trades if t["event_ms"] < cut], [t for t in trades if t["event_ms"] >= cut]


def flush_trades(base_ms: int, windows: int = 6) -> list[dict]:
    """Mỗi mã một giao dịch ở rất xa phía sau để watermark vượt qua mọi cửa sổ thật (các cửa sổ này không được kiểm tra)."""
    far = base_ms + (windows + 20) * WINDOW_S * 1000
    return [{"symbol": s, "event_ms": far + i, "price": 1.0, "size": 1, "trade_id": 900_000 + i} for i, s in enumerate(SYMBOLS)]


def expected_windows(acked: list[dict], run_id: str, base_ms: int, windows: int = 6) -> dict[tuple[str, int], dict]:
    from modules.data_pipeline.windowing import aggregate
    rows = [{**t, "ingest_ms": t["event_ms"] + 5, "seq": n, "data_source": "live", "run_id": run_id} for n, t in enumerate(acked, 1)]
    end_limit = base_ms + windows * WINDOW_S * 1000
    return {(r["symbol"], r["window_end_ms"]): r for r in aggregate(rows, WINDOW_S) if r["window_end_ms"] <= end_limit}


def _validate_agg():
    """Dùng lại bộ kiểm tra message cửa sổ của scripts/verify_redpanda_flow.py (trường bắt buộc, OHLC nhất quán)."""
    import importlib.util
    spec = importlib.util.spec_from_file_location("verify_redpanda_flow", ROOT / "scripts" / "verify_redpanda_flow.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.validate_agg


def parse_messages(raw_values: list[bytes]) -> tuple[list[dict], list[str]]:
    """Giải mã JSON; message hỏng được trả về riêng (không làm sập bài diễn tập)."""
    docs, bad = [], []
    for raw in raw_values:
        try:
            doc = json.loads(raw)
            if not isinstance(doc, dict):
                raise ValueError("không phải object JSON")
            docs.append(doc)
        except (json.JSONDecodeError, UnicodeDecodeError, ValueError, TypeError) as exc:
            bad.append(f"{type(exc).__name__}: {str(raw)[:60]}")
    return docs, bad


def _ms(text: str) -> int:
    from datetime import datetime, timezone
    return int(datetime.strptime(text[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc).timestamp() * 1000)


def _window_end_ms(message: dict) -> int:
    return _ms(message["window_end"])


def compare(expected: dict, got_messages: list[dict], undecodable: list[str] | None = None,
            symbols: list[str] | None = None, run_id: str | None = None, window_seconds: int = WINDOW_S) -> dict:
    """So khớp từng cửa sổ KỲ VỌNG và kiểm tra MỌI message ở topic agg, kể cả message ngoài tập kỳ vọng.

    Ngoài thiếu/sai trường/lặp, báo cáo: cửa sổ ngoài tập kỳ vọng (ví dụ cửa sổ của giao dịch đẩy watermark bị đóng sớm),
    mã ngoài danh sách, cửa sổ lệch biên (`window_end` không chia hết cho độ dài cửa sổ, hoặc `window_end - window_start` sai),
    message sai định dạng/OHLC bất nhất, sai nguồn gốc (`data_source` ≠ live, `run_id` lạ, `run_count` ≠ 1) và message không giải mã được.
    """
    validate_agg = _validate_agg()
    symbols = symbols or SYMBOLS
    undecodable = undecodable or []
    by_key: dict[tuple[str, int], list[dict]] = {}
    invalid, misaligned, foreign, provenance = [], [], [], []
    unreadable_window = []
    for m in got_messages:
        problems = validate_agg(m)
        if problems:
            invalid.append((m.get("symbol"), m.get("window_end"), problems))
            if any(p.startswith("thiếu trường window_end") or p.startswith("thiếu trường symbol") for p in problems):
                unreadable_window.append(m)
                continue
        try:
            end_ms = _window_end_ms(m)
        except (KeyError, ValueError, TypeError):
            invalid.append((m.get("symbol"), m.get("window_end"), ["window_end không đọc được"]))
            continue
        if m.get("symbol") not in symbols:
            foreign.append((m.get("symbol"), m.get("window_end")))
        try:
            start_ms = _ms(m["window_start"])
        except (KeyError, ValueError, TypeError):
            start_ms = None
        if end_ms % (window_seconds * 1000) != 0 or (start_ms is not None and end_ms - start_ms != window_seconds * 1000):
            misaligned.append((m.get("symbol"), m.get("window_end"), m.get("window_start")))
        has_provenance = all(k in m for k in ("data_source", "run_id", "run_count"))    # thiếu trường đã được tính ở invalid
        if has_provenance and (m["data_source"] != "live" or (run_id is not None and m["run_id"] != run_id) or m["run_count"] != 1):
            provenance.append((m.get("symbol"), m.get("window_end"), m.get("data_source"), m.get("run_id"), m.get("run_count")))
        by_key.setdefault((m.get("symbol"), end_ms), []).append(m)
    missing, mismatched, dup_identical, dup_differ = [], [], 0, 0
    for key, exp in sorted(expected.items()):
        msgs = by_key.get(key)
        if not msgs:
            missing.append(key)
            continue
        if len(msgs) > 1:
            same = all(x == msgs[0] for x in msgs[1:])
            dup_identical += same
            dup_differ += not same
        m = msgs[0]
        try:
            got = {"open": m["open_price"], "high": m["high_price"], "low": m["low_price"], "close": m["close_price"],
                   "volume": m["volume"], "trade_count": m["trade_count"], "last_event_ms": m["last_event_ms"]}
            diff = {k: (got[k], exp[k]) for k in got if abs(float(got[k]) - float(exp[k])) > 1e-9}
        except (KeyError, TypeError, ValueError):
            diff = {"message": "thiếu trường"}
        if diff:
            mismatched.append((key, diff))
    unexpected = sorted((k, len(v)) for k, v in by_key.items() if k not in expected)
    return {"expected": len(expected), "total_messages": len(got_messages) + len(undecodable), "missing": missing,
            "mismatched": mismatched, "duplicates_identical": dup_identical, "duplicates_different": dup_differ,
            "unexpected_windows": unexpected, "invalid_messages": invalid, "misaligned": misaligned,
            "foreign_symbols": foreign, "wrong_provenance": provenance, "undecodable": undecodable}


def summarize_problems(res: dict, limit: int = 5) -> list[str]:
    """Các dòng mô tả ngắn cho mọi loại bất thường (để in ra và để test)."""
    lines = []
    for label, key in (("cửa sổ NGOÀI tập kỳ vọng", "unexpected_windows"), ("message sai định dạng/OHLC", "invalid_messages"),
                       ("cửa sổ lệch biên", "misaligned"), ("mã ngoài danh sách", "foreign_symbols"),
                       ("sai nguồn gốc (data_source/run_id/run_count)", "wrong_provenance"), ("không giải mã được", "undecodable")):
        items = res.get(key, [])
        if items:
            lines.append(f"{label}: {len(items)} -> " + "; ".join(str(i) for i in items[:limit]))
    return lines


# ----------------------------------------------------------------------------- hạ tầng thật
def kill_tree(proc: subprocess.Popen) -> None:
    import psutil
    try:
        parent = psutil.Process(proc.pid)
    except psutil.NoSuchProcess:
        return
    for child in parent.children(recursive=True):
        try:
            child.kill()
        except psutil.NoSuchProcess:
            pass
    try:
        parent.kill()
    except psutil.NoSuchProcess:
        pass
    proc.wait(timeout=30)


def start_flink(env: dict, log_path: Path, fresh: bool) -> subprocess.Popen:
    cmd = [sys.executable, "-m", "modules.data_pipeline.flink_job"] + (["--fresh"] if fresh else [])
    return subprocess.Popen(cmd, cwd=ROOT, env=env, stdout=open(log_path, "ab"), stderr=subprocess.STDOUT)


def read_status(path: Path) -> dict:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}


def wait_for(predicate, timeout: float, what: str, poll: float = 2.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(poll)
    raise TimeoutError(f"Quá {timeout:.0f}s khi chờ: {what}")


_SEQ = itertools.count(1)            # số thứ tự toàn cục như seq của Producer thật (không quay về 1 giữa các pha)


def produce_acked(producer, topic: str, trades: list[dict], run_id: str) -> list[dict]:
    """Gửi và trả về CHỈ các giao dịch được Redpanda xác nhận (đúng quy tắc tập tham chiếu của dự án)."""
    acked: list[dict] = []

    def make_cb(t):
        def cb(err, msg):
            if err is None:
                acked.append(t)
        return cb

    for t in trades:
        payload = {**t, "ingest_ms": t["event_ms"] + 5, "seq": next(_SEQ), "data_source": "live", "run_id": run_id}
        producer.produce(topic, key=t["symbol"].encode(), value=json.dumps(payload).encode(), on_delivery=make_cb(t))
        producer.poll(0)
    producer.flush(30)
    return acked


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--keep", action="store_true", help="Giữ topic và thư mục tạm")
    ap.add_argument("--timeout", type=int, default=240, help="Thời gian chờ tối đa mỗi bước (giây)")
    args = ap.parse_args()
    from confluent_kafka import Consumer, Producer
    from confluent_kafka.admin import AdminClient, NewTopic

    from modules.data_pipeline import config as cfg
    from modules.data_pipeline.flink_job import latest_checkpoint

    uid = uuid.uuid4().hex[:8]
    raw_topic, agg_topic, run_id = f"drill.raw.{uid}", f"drill.agg.{uid}", f"drill-{uid}"
    tmp = Path(tempfile.mkdtemp(prefix=f"drill_{uid}_"))
    (tmp / "stock").mkdir()
    env = {**os.environ, "TOPIC_RAW": raw_topic, "TOPIC_AGG": agg_topic, "STOCK_DATA_DIR": str(tmp / "stock"),
           "FLINK_CHECKPOINT_DIR": str(tmp / "ckpt"), "FLINK_CHECKPOINT_INTERVAL_MS": "3000",
           "PYTHONPATH": str(ROOT), "PYFLINK_CLIENT_EXECUTABLE": sys.executable}
    flink_log, status_file = tmp / "flink.log", tmp / "stock" / "flink_status.json"
    admin = AdminClient({"bootstrap.servers": cfg.KAFKA_BOOTSTRAP})
    for fut in admin.create_topics([NewTopic(t, num_partitions=3, replication_factor=1) for t in (raw_topic, agg_topic)]).values():
        fut.result(15)
    print(f"Topic: {raw_topic}, {agg_topic}; thư mục tạm: {tmp}")
    producer = Producer({"bootstrap.servers": cfg.KAFKA_BOOTSTRAP, "enable.idempotence": True})
    base_ms = window_start_ms(cfg.utc_now_ms())
    trades = build_trades(base_ms)
    phase1, phase2 = split_phases(trades, base_ms)
    flink = None
    ok = False
    try:
        print("1) Chạy Flink mới...")
        flink = start_flink(env, flink_log, fresh=True)
        wait_for(lambda: read_status(status_file).get("state") == "running", args.timeout, "Flink chuyển sang running")
        time.sleep(20)                                           # để source Kafka gắn offset 'latest' trước khi gửi
        print(f"2) Gửi pha 1: {len(phase1)} giao dịch")
        acked = produce_acked(producer, raw_topic, phase1, run_id)
        t_sent = time.time()
        wait_for(lambda: (c := latest_checkpoint(tmp / "ckpt")) and (c / "_metadata").stat().st_mtime > t_sent + 3,
                 args.timeout, "checkpoint mới sau khi gửi pha 1")
        print("3) KILL toàn bộ tiến trình Flink (giả lập sự cố)")
        kill_tree(flink)
        print(f"4) Gửi pha 2 khi Flink đang tắt: {len(phase2)} giao dịch")
        acked += produce_acked(producer, raw_topic, phase2, run_id)
        print("5) Chạy lại Flink (không --fresh)")
        flink = start_flink(env, flink_log, fresh=False)
        status = wait_for(lambda: (s := read_status(status_file)).get("state") == "running" and s, args.timeout, "Flink chạy lại")
        restored = status.get("restored_from")
        print(f"   restored_from = {restored}")
        time.sleep(15)
        print("6) Gửi giao dịch đẩy watermark và đối chiếu")
        produce_acked(producer, raw_topic, flush_trades(base_ms), run_id)
        expected = expected_windows(acked, run_id, base_ms)
        consumer = Consumer({"bootstrap.servers": cfg.KAFKA_BOOTSTRAP, "group.id": f"drill-{uid}", "auto.offset.reset": "earliest",
                             "enable.auto.commit": False})
        consumer.subscribe([agg_topic])
        raw_values: list[bytes] = []
        deadline = time.time() + args.timeout
        while time.time() < deadline:
            msg = consumer.poll(2.0)
            if msg is not None and not msg.error():
                raw_values.append(msg.value())
            docs, bad = parse_messages(raw_values)
            if docs and compare(expected, docs, bad, SYMBOLS, run_id)["missing"] == []:
                # đã đủ cửa sổ kỳ vọng: chờ thêm để thu nốt bản ghi lặp và MỌI message bất thường (nếu có)
                quiet_until = time.time() + 15
                while time.time() < quiet_until:
                    msg = consumer.poll(1.0)
                    if msg is not None and not msg.error():
                        raw_values.append(msg.value())
                        quiet_until = time.time() + 15
                break
        consumer.close()
        docs, bad = parse_messages(raw_values)
        res = compare(expected, docs, bad, SYMBOLS, run_id)
        print(f"   giao dịch xác nhận: {len(acked)}; cửa sổ mong đợi: {res['expected']}; nhận {res['total_messages']} message")
        print(f"   thiếu: {len(res['missing'])}; sai trường: {len(res['mismatched'])}; "
              f"lặp giống hệt: {res['duplicates_identical']}; lặp khác nhau: {res['duplicates_different']}")
        for key, diff in res["mismatched"][:5]:
            print(f"   SAI {key}: {diff}")
        for line in summarize_problems(res):
            print("   BẤT THƯỜNG " + line)
        no_other = not any(res[k] for k in ("unexpected_windows", "invalid_messages", "misaligned", "foreign_symbols",
                                            "wrong_provenance", "undecodable"))
        checks = [(bool(restored), "Flink khôi phục từ checkpoint sau khi bị kill"),
                  (not res["missing"], "Không thiếu cửa sổ nào (kể cả cửa sổ trải qua lần kill và dữ liệu gửi khi Flink tắt)"),
                  (not res["mismatched"], "Mọi trường khớp đáp án Python (gồm cặp giao dịch cùng event_ms)"),
                  (res["duplicates_different"] == 0, "Bản ghi lặp (nếu có) giống hệt nhau"),
                  (no_other, "Không có message bất thường ngoài tập kỳ vọng (cửa sổ lạ, mã lạ, lệch biên, sai OHLC, sai nguồn gốc, hỏng JSON)")]
        for good, text in checks:
            print(("ĐẠT " if good else "LỖI ") + text)
        ok = all(g for g, _ in checks)
    except Exception as exc:  # noqa: BLE001
        print(f"LỖI: {type(exc).__name__}: {exc}\nXem log Flink: {flink_log}")
    finally:
        if flink is not None:
            kill_tree(flink)
        if not args.keep:
            admin.delete_topics([raw_topic, agg_topic])
            if ok:
                shutil.rmtree(tmp, ignore_errors=True)
    print("ĐẠT: diễn tập Redpanda + Flink thành công." if ok else "KHÔNG ĐẠT.")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
