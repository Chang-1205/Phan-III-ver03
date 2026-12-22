"""Kiểm chứng câu SQL gom cửa sổ của job Flink bằng Flink THẬT, không cần Redpanda hay JAR Kafka.

    python scripts/verify_flink_sql.py

Thay riêng hai bảng Kafka bằng nguồn tệp JSON hữu hạn, GIỮ NGUYÊN câu SELECT trong `flink_job.build_sql()`, rồi so kết quả
từng trường với `windowing.aggregate` (đáp án Python). Có kịch bản Producer khởi động lại giữa một cửa sổ (đổi run_id):
kết quả đúng phải là MỘT dòng cho cửa sổ đó với run_count = 2 và đủ giao dịch của cả hai lần chạy.
Cần PyFlink và Java. Kết quả chỉ chứng minh logic SQL; việc đọc/ghi Kafka vẫn cần kiểm chứng với Redpanda thật.
"""
from __future__ import annotations

import json
import re
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

BASE = 1_800_000_000_000 - (1_800_000_000_000 % 60_000)      # đầu một cửa sổ 60 giây


def sample_trades() -> list[dict]:
    counter = {"n": 0}

    def t(sym, off_s, price, size, run, ingest_lag=100, trade_id=None):
        counter["n"] += 1
        ev = BASE + int(round(off_s * 1000))
        return {"symbol": sym, "price": price, "size": size, "event_ms": ev, "ingest_ms": ev + ingest_lag,
                "data_source": "live", "run_id": run, "trade_id": trade_id if trade_id is not None else counter["n"],
                "seq": counter["n"]}
    trades_ = [
        t("AAPL", 1, 100.0, 10, "runA"), t("AAPL", 5, 101.5, 20, "runA"),
        t("AAPL", 31, 99.0, 5, "runB"), t("AAPL", 55, 102.0, 7, "runB"),     # Producer khởi động lại giữa cửa sổ
        # Hai giao dịch CÙNG event_ms: trade_id 901 (giá 112) đến sau theo seq nhưng có ingest_ms NHỎ hơn.
        # Đúng ngữ nghĩa: sắp theo (event_ms, trade_id) nên giá đóng cửa là 112; nếu sắp theo ingest_ms sẽ ra 111.
        t("AAPL", 58, 111.0, 2, "runB", ingest_lag=900, trade_id=900), t("AAPL", 58, 112.0, 3, "runB", ingest_lag=50, trade_id=901),
        t("AAPL", 65, 103.0, 4, "runB"), t("AAPL", 70, 104.0, 6, "runB"),     # cửa sổ kế tiếp
        t("MSFT", 2, 400.0, 3, "runA"), t("MSFT", 62, 401.0, 8, "runB"),
    ]
    # Ghi theo thứ tự thời gian: nếu mã này nằm trọn phía sau mã kia, watermark của mã trước sẽ khiến giao dịch của
    # mã sau bị coi là muộn và bị loại (đúng ngữ nghĩa Flink, nhưng không phải điều bài kiểm tra này muốn đo).
    return sorted(trades_, key=lambda x: x["event_ms"])


def retarget(ddl: str, with_clause: str) -> str:
    head = re.split(r"\)\s*WITH\s*\(", ddl, maxsplit=1)[0]
    return f"{head}) WITH ({with_clause})"


def drill_trades() -> list[dict]:
    """Bộ dữ liệu của scripts/drill_redpanda_flink.py (6 cửa sổ x 5 mã, có cặp cùng event_ms), để chắc đáp án của bản diễn tập đúng."""
    import importlib.util
    spec = importlib.util.spec_from_file_location("drill_redpanda_flink", ROOT / "scripts" / "drill_redpanda_flink.py")
    drill = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(drill)
    base = drill.window_start_ms(1_800_000_000_000)
    out = []
    for n, t in enumerate(drill.build_trades(base), 1):
        out.append({**t, "ingest_ms": t["event_ms"] + 5, "data_source": "live", "run_id": "drill", "seq": n})
    return out


def run_case(name: str, trades: list[dict]) -> int:
    from datetime import datetime, timezone

    from pyflink.table import EnvironmentSettings, TableEnvironment

    from modules.data_pipeline.flink_job import build_sql
    from modules.data_pipeline.windowing import aggregate

    print(f"== {name}: {len(trades)} giao dịch ==")
    with tempfile.TemporaryDirectory() as tmp:
        src = Path(tmp) / "raw"
        src.mkdir()
        (src / "trades.json").write_text("\n".join(json.dumps(x) for x in trades), encoding="utf-8")
        source_ddl, sink_ddl, insert_sql = build_sql()
        t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
        t_env.get_config().set("parallelism.default", "1")
        t_env.get_config().set("table.local-time-zone", "UTC")
        t_env.execute_sql(retarget(source_ddl, f"'connector'='filesystem','path'='{src.as_uri()}','format'='json'"))
        t_env.execute_sql(retarget(sink_ddl, "'connector'='blackhole'"))
        select_sql = insert_sql.strip().replace("INSERT INTO agg_prices", "", 1)
        with t_env.execute_sql(select_sql).collect() as it:
            rows = [tuple(r) for r in it]

    expected = aggregate(trades, 60)
    bad = 0
    for e in expected:
        end = datetime.fromtimestamp(e["window_end_ms"] / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        match = [r for r in rows if r[0] == e["symbol"] and r[5].startswith(end)]
        if len(match) != 1:
            print(f"LỖI {e['symbol']} cửa sổ {e['window_end_ms']}: Flink trả {len(match)} dòng (cần đúng 1)")
            bad += 1
            continue
        r = match[0]
        got = {"run_id": r[2], "run_count": r[3], "open": r[6], "high": r[7], "low": r[8], "close": r[9],
               "volume": r[10], "trade_count": r[11], "last_event_ms": r[12], "last_ingest_ms": r[13]}
        diff = {k: (got[k], e[k]) for k in got if got[k] != e[k]}
        if diff or len(expected) <= 6:
            print(("ĐẠT " if not diff else "LỖI ") + f"{e['symbol']} {r[5]} run_id={r[2]} run_count={r[3]} trades={r[11]}"
                  + (f" khác Python: {diff}" if diff else ""))
        bad += bool(diff)
    if len(rows) != len(expected):
        print(f"LỖI số dòng: Flink {len(rows)} ≠ Python {len(expected)}")
        bad += 1
    print(f"-> {len(expected) - bad}/{len(expected)} cửa sổ khớp" if bad else f"-> ĐẠT: {len(expected)}/{len(expected)} cửa sổ khớp đáp án Python")
    return bad


def main() -> int:
    bad = run_case("kịch bản restart giữa cửa sổ + giao dịch cùng event_ms", sample_trades())
    bad += run_case("bộ dữ liệu của scripts/drill_redpanda_flink.py (6 cửa sổ x 5 mã)", drill_trades())
    print("ĐẠT: SQL Flink khớp đáp án Python ở cả hai bộ dữ liệu." if not bad else f"{bad} lỗi.")
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
