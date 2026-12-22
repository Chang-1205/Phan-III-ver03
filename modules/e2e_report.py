"""Ghi nhận kết quả chạy end-to-end thật (P0 Tích hợp) vào data/e2e_report.md.

Chạy SAU KHI đã vận hành toàn bộ hệ thống theo README (Redpanda, Flink, Consumer, hai worker, Collector,
Producer) trong một phiên giao dịch Mỹ:

    python -m modules.e2e_report [--since 2026-12-19T14:30:00Z]

Script chỉ ĐỌC các file trạng thái, SQLite, log; không bịa số liệu. Mục nào chưa có dữ liệu sẽ ghi
"CHƯA CÓ DỮ LIỆU" và đánh dấu KHÔNG ĐẠT để không nhầm là đã kiểm chứng. Mỗi tiêu chí PASS/FAIL tương ứng
một mục trong checklist nhận xét.
"""
from __future__ import annotations

import argparse
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from modules.data_pipeline import config as acfg
from modules.data_pipeline import evaluate_pipeline as ep
from modules.sentiment import config as ncfg
from modules.sentiment import evaluate as nev
from modules.sentiment import storage
from modules.symbols import experiment_symbol_count


def _mark(ok: bool | None) -> str:
    return "✅ ĐẠT" if ok else ("⚠️ CHƯA CÓ DỮ LIỆU" if ok is None else "❌ KHÔNG ĐẠT")


def collect(since: str | None = None, run_ids: list[str] | None = None) -> dict:
    since_ms = int(ep.to_ms(pd.Series([since])).iloc[0]) if since else None
    raw, agg = ep.load_raw(since_ms, run_ids, "live"), ep.load_agg(since_ms, run_ids, "live")
    pipeline = ep.compute_report(raw, agg)
    news = storage.load()
    real = news[news["provider"] != "demo"] if not news.empty else news
    return {"pipeline": pipeline, "news": real, "raw": raw, "agg": agg,
            "producer": acfg.read_status(acfg.PRODUCER_STATUS), "flink": acfg.read_status(acfg.FLINK_STATUS),
            "consumer": acfg.read_status(acfg.CONSUMER_STATUS), "collector": ncfg.read_status(ncfg.COLLECTOR_STATUS),
            "finbert": ncfg.read_status(ncfg.FINBERT_STATUS), "lexicon": ncfg.read_status(ncfg.LEXICON_STATUS)}


def criteria(d: dict) -> list[tuple[str, bool | None, str]]:
    rep, flink, coll = d["pipeline"], d["flink"], d["collector"]
    out: list[tuple[str, bool | None, str]] = []
    sy = rep.get("symbols", {})
    out.append(("III.A · Đúng 5 mã trong dữ liệu thực nghiệm", (sy.get("ok") if sy.get("n") else None),
                f"quan sát {sy.get('n', 0)} mã: {', '.join(sy.get('observed', [])) or '—'}; yêu cầu {experiment_symbol_count() or 'không ép'}"))
    pv = rep.get("provenance", {})
    out.append(("III.A · Tập tham chiếu chỉ gồm giao dịch Redpanda đã xác nhận, lọc theo lần chạy",
                (pv.get("raw_legacy_rows", 1) == 0 and bool(pv.get("raw_run_ids"))) if pv.get("raw_run_ids") or pv.get("raw_legacy_rows") else None,
                f"run_id: {', '.join(pv.get('raw_run_ids', [])) or '—'}; dòng log cũ: {pv.get('raw_legacy_rows', '—')}; cửa sổ qua restart: {pv.get('windows_spanning_restart', '—')}"))
    out.append(("III.A · Không có giao dịch trùng `trade_id` trong log thô (khử trùng hoạt động, kể cả qua restart)",
                (pv.get("duplicate_trade_ids", 1) == 0) if pv.get("raw_run_ids") else None,
                f"{pv.get('duplicate_trade_ids', '—')} trade_id trùng"))
    ack = (d["producer"] or {}).get("ack_store")
    out.append(("III.A · Kho xác nhận giao dịch của Producer không lỗi (không suy giảm, không mất bản ghi)",
                (ack.get("state") == "ok" and ack.get("flush_failures", 1) == 0 and ack.get("dropped", 1) == 0 and not (d["producer"] or {}).get("raw_log_errors")) if ack else None,
                (f"state {ack.get('state')}, lỗi ghi {ack.get('flush_failures')}, bỏ {ack.get('dropped')}, lỗi raw log {(d['producer'] or {}).get('raw_log_errors', 0)}" if ack else "chưa có trạng thái Producer")))
    ckpt = flink.get("latest_checkpoint")
    out.append(("III.A · Flink có checkpoint hoàn tất", (bool(ckpt) if flink else None),
                f"mới nhất: {ckpt or '—'}; khôi phục từ: {flink.get('restored_from') or 'không (chạy mới)'}"))
    late = rep.get("late_data", {})
    rec = late.get("reconciliation", {})
    out.append(("III.A · Có thống kê giao dịch đến muộn so với Watermark", (True if rec.get("n_flink") is not None else None) if late else None,
                f"Flink loại {rec.get('dropped_by_flink', '—')} / {rec.get('n_raw', '—')} giao dịch; mô phỏng muộn "
                f"{late.get('simulated', {}).get('late_after_watermark', '—')}" if late else "chưa có giao dịch thô"))
    cont = rep.get("continuity", {})
    out.append(("III.A · Độ phủ cửa sổ so với tính lại bằng Python ≥ 99%", (cont.get("coverage", 0) >= 0.99) if cont else None,
                f"độ phủ {cont.get('coverage', float('nan')) * 100:.2f}%" if cont else "chưa đủ dữ liệu"))
    cor = rep.get("correctness", {})
    out.append(("III.A · Kết quả Flink khớp Python mọi trường", (cor.get("all_match") == cor.get("windows_compared")) if cor else None,
                f"{cor.get('all_match', 0)}/{cor.get('windows_compared', 0)} cửa sổ khớp hoàn toàn" if cor else "chưa đủ dữ liệu"))
    lat = rep.get("latency", {})
    p95 = lat.get("exchange_to_csv", {}).get("p95") if lat else None
    rec_ = rep.get("late_data", {}).get("reconciliation", {})
    out.append(("III.A · Đã đo độ trễ P95 (sàn → SQLite) và tỷ lệ giao dịch muộn trong lần chạy Live",
                (p95 is not None and rec_.get("dropped_rate") is not None) if lat else None,
                (f"P95 {p95:.2f} giây; Flink loại {rec_.get('dropped_rate', float('nan')) * 100:.3f}% giao dịch" if p95 is not None and rec_ else "chưa đủ dữ liệu")))
    for key, name in (("finbert", "FinBERT"), ("lexicon", "Từ điển")):
        w = d[key]
        out.append((f"III.B · Worker {name} commit offset thủ công sau khi lưu", (w.get("committed_batches", 0) > 0) if w else None,
                    f"commit {w.get('committed_batches', 0)} lô, thử lại {w.get('retries', 0)}, dead-letter {w.get('dead_lettered', 0)}" if w else "chưa chạy"))
    out.append(("III.B · Collector xác nhận gửi bằng delivery callback", (coll.get("delivery_confirmed", 0) > 0) if coll else None,
                f"xác nhận {coll.get('delivery_confirmed', 0)}, lỗi {coll.get('delivery_failed_events', 0)}, loại {coll.get('delivery_dropped', 0)}" if coll else "chưa chạy"))
    out.append(("III.B · Truy vấn chồng lấn được bật", (coll.get("overlap_seconds", 0) > 0) if coll else None,
                f"overlap {coll.get('overlap_seconds', '—')} giây"))
    miss = ncfg.missing_aliases()
    out.append(("III.B · Mọi mã đều có alias công ty (nếu đổi 5 mã mặc định)", not miss,
                "đủ alias" if not miss else "thiếu alias: " + ", ".join(miss)))
    news = d["news"]
    cov = nev.model_coverage(news) if not news.empty else {}
    fin_rows = news[news["model"] == "finbert"] if not news.empty else news
    non_en = int((fin_rows["language"].fillna("en") != "en").sum()) if not fin_rows.empty and "language" in fin_rows else 0
    out.append(("III.B · FinBERT chỉ chấm tiếng Anh", (non_en == 0) if not fin_rows.empty else None, f"{non_en} bản ghi FinBERT không phải tiếng Anh"))
    out.append(("III.B · FinBERT và Lexicon cùng tập tin (phần lệch được giải thích)",
                (len(cov.get("models", {})) > 1) or None, f"mỗi mô hình {cov.get('models', {})}; chung {cov.get('common', 0)}; chỉ có ở một mô hình {cov.get('only', {})}"))
    return out


def render(d: dict) -> str:
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%SZ")
    L = ["# Kết quả chạy end-to-end", "", f"Thời điểm lập báo cáo: {now}", "",
         "Báo cáo này do `python -m modules.e2e_report` sinh từ dữ liệu của lần chạy thật; không có số liệu nhập tay.", "",
         "## 1. Tiêu chí kiểm tra", "", "| Tiêu chí | Kết quả | Số liệu |", "|---|---|---|"]
    for name, ok, detail in criteria(d):
        L.append(f"| {name} | {_mark(ok)} | {detail} |")
    L += ["", "## 2. Kết quả thực nghiệm III.A (mục 3.6)", "", ep.render_markdown(d["pipeline"]), "",
          "## 3. Thống kê tin tức III.B"]
    news = d["news"]
    if news.empty:
        L += ["", "CHƯA CÓ DỮ LIỆU tin thật."]
    else:
        sq = nev.source_quality_report(news)
        L += ["", f"- Bản ghi (bài × mã × mô hình): {len(news):,}; bài khác nhau: {news['news_id'].nunique():,}",
              f"- Khoảng thời gian tin: {news['published_at'].min():%Y-%m-%d %H:%M} → {news['published_at'].max():%Y-%m-%d %H:%M} UTC", "",
              "| Nguồn | Bài | Mã được phủ | Headline nhắc công ty (%) | Chỉ gắn mã (%) | Thiếu tóm tắt (%) |", "|---|---|---|---|---|---|"]
        for r in sq.itertuples(index=False):
            L.append(f"| {r[0]} | {r[1]} | {r[2]} | {r[5]:.0f} | {r[6]:.0f} | {r[7]:.0f} |")
    return "\n".join(L) + "\n"


def make_evidence_bundle(d: dict, report_text: str, out_dir: Path | None = None) -> Path:
    """Gom bằng chứng của CÙNG MỘT lần chạy vào một thư mục: báo cáo, trạng thái, checkpoint, tóm tắt SQLite, phiên bản.

    Ảnh chụp màn hình (Redpanda Console, dashboard...) phải chụp ngay sau lệnh này để cùng một lần chạy; xem
    screenshots/CHECKLIST.md trong thư mục kết quả.
    """
    import json
    import platform
    import shutil
    import sys
    from importlib.metadata import PackageNotFoundError, version

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out = out_dir or (acfg.ROOT / "data" / "evidence" / stamp)
    (out / "screenshots").mkdir(parents=True, exist_ok=True)
    (out / "report").mkdir(exist_ok=True)
    (out / "status").mkdir(exist_ok=True)
    (out / "sqlite").mkdir(exist_ok=True)
    (out / "report" / "e2e_report.md").write_text(report_text, encoding="utf-8")
    for src in (acfg.EVAL_REPORT, ncfg.NEWS_DIR / "evaluation_report.md"):
        if src.is_file():
            shutil.copy2(src, out / "report" / src.name)
    for src in [*acfg.DATA_DIR.glob("*_status.json"), *ncfg.NEWS_DIR.glob("*_status.json")]:
        shutil.copy2(src, out / "status" / src.name)
    for src in (acfg.INVALID_LOG, ncfg.DEAD_LETTER, ncfg.NEWS_DIR / "source_log.jsonl"):
        if src.is_file():
            shutil.copy2(src, out / "status" / src.name)
    kiem_thu = acfg.ROOT / "docs" / "kiem_thu"
    if kiem_thu.is_dir():                                   # log kiểm chứng do run_and_log.py tạo: gom cùng một nơi với dữ liệu lần chạy
        (out / "kiem_thu").mkdir(exist_ok=True)
        for src in kiem_thu.glob("*_ket_qua.txt"):
            shutil.copy2(src, out / "kiem_thu" / src.name)
    ck = acfg.FLINK_CHECKPOINT_DIR
    lines = sorted(str(p.relative_to(ck)) for p in ck.rglob("*") if p.is_file()) if ck.exists() else []
    (out / "status" / "flink_checkpoint_tree.txt").write_text("\n".join(lines) or "(chưa có checkpoint)", encoding="utf-8")
    agg = d["agg"]
    if not agg.empty:
        summary = agg.groupby("symbol").agg(windows=("timestamp", "count"), first_window=("timestamp", "min"),
                                           last_window=("timestamp", "max"), trades=("trade_count", "sum"),
                                           volume=("volume", "sum"), restart_windows=("run_count", lambda s: int((s > 1).sum()))
                                           if "run_count" in agg else ("timestamp", "count"))
        summary.to_csv(out / "sqlite" / "agg_prices_summary.csv", encoding="utf-8")
        agg.sort_values("window_end_ms").tail(100).to_csv(out / "sqlite" / "agg_prices_last100.csv", index=False, encoding="utf-8")
    news = d["news"]
    if not news.empty:
        news.groupby(["provider", "model", "label"]).size().rename("n").reset_index().to_csv(
            out / "sqlite" / "news_scored_summary.csv", index=False, encoding="utf-8")
    versions = {}
    for pkg in ("apache-flink", "confluent-kafka", "pandas", "streamlit", "alpaca-py"):
        try:
            versions[pkg] = version(pkg)
        except PackageNotFoundError:
            versions[pkg] = None
    jar_version = (acfg.ROOT / "jars" / "flink-sql-connector-kafka.version")
    import hashlib
    lock_hashes = {}
    for name in ("requirements.lock.txt", "environment_lock.json"):
        f = acfg.ROOT / name
        if f.is_file():
            (out / "lock").mkdir(exist_ok=True)
            shutil.copy2(f, out / "lock" / name)
            lock_hashes[name] = hashlib.sha256(f.read_bytes()).hexdigest()
    manifest = {"created_utc": stamp, "lock_sha256": lock_hashes, "python": sys.version.split()[0], "os": platform.platform(), "packages": versions,
                "kafka_connector": jar_version.read_text(encoding="utf-8").strip() if jar_version.is_file() else None,
                "run_ids": d["pipeline"].get("provenance", {}).get("raw_run_ids", []),
                "symbols": d["pipeline"].get("symbols", {}).get("observed", [])}
    (out / "MANIFEST.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    (out / "screenshots" / "CHECKLIST.md").write_text(
        "# Chụp ngay sau khi tạo gói bằng chứng này (cùng một lần chạy)\n\n"
        "- [ ] `redpanda_console_topics.png`: http://localhost:8080, Topics `stock.raw`, `stock.agg.1m`, `news.raw`, `news.scored`\n"
        "- [ ] `redpanda_console_groups.png`: Consumer Groups, lag ≈ 0\n"
        "- [ ] `flink_checkpoint.png`: thư mục checkpoint (đối chiếu `status/flink_checkpoint_tree.txt`) và dòng log khôi phục\n"
        "- [ ] `sqlite_agg_prices.png`: bảng `agg_prices` (đối chiếu `sqlite/agg_prices_summary.csv`)\n"
        "- [ ] `dashboard_iiia.png`, `dashboard_iiib.png`\n"
        "- [ ] `e2e_report.png`: `report/e2e_report.md`\n", encoding="utf-8")
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description="Sinh báo cáo end-to-end từ lần chạy thật")
    ap.add_argument("--bundle", action="store_true", help="Gom bằng chứng cùng lần chạy vào data/evidence/<thời điểm>/")
    ap.add_argument("--since", help="Chỉ tính dữ liệu sau mốc UTC, ví dụ 2026-12-19T14:30:00Z")
    ap.add_argument("--run-id", help="Các run_id của lần thực nghiệm (phân cách dấu phẩy); mặc định: tất cả run live")
    args = ap.parse_args()
    data = collect(args.since, [x.strip() for x in args.run_id.split(",")] if args.run_id else None)
    text = render(data)
    out = acfg.ROOT / "data" / "e2e_report.md"
    out.write_text(text, encoding="utf-8")
    print(text)
    print(f"Đã lưu {out}")
    if args.bundle:
        print(f"Gói bằng chứng: {make_evidence_bundle(data, text)}")


if __name__ == "__main__":
    main()
