"""Đánh giá pipeline cho mục 3.6 của báo cáo.

Dữ liệu vào:
  data/stock/raw_trades.csv  : giao dịch thô do Producer ghi lại (symbol,event_ms,price,size,ingest_ms)
  data/stock/pipeline.db     : kết quả Flink do Consumer ghi (bảng agg_prices)

Đầu ra: bảng số liệu in ra màn hình và lưu vào data/stock/evaluation_report.md
  1. Thông lượng   : số giao dịch, tốc độ trung bình và đỉnh (giao dịch/giây)
  2. Độ trễ        : sàn -> Producer, sàn -> CSV (đầu cuối), sau khi đóng cửa sổ
  3. Độ chính xác  : tính lại cửa sổ bằng Python từ giao dịch thô rồi so với kết quả Flink
  4. Tính liên tục : cửa sổ có giao dịch nhưng không có kết quả; khoảng lặng dài nhất
  5. Dữ liệu đến muộn so với Watermark: ước lượng bằng mô phỏng theo thứ tự đến + đối chiếu số giao dịch
     bị Flink loại (raw trừ trade_count) ở các cửa sổ đã đóng
  6. Bản ghi lỗi (invalid_records.jsonl), số mã cổ phiếu thực tế, nguồn gốc dữ liệu (run_id, cửa sổ qua restart)

Chạy:  python -m modules.data_pipeline.evaluate_pipeline [--since 2026-12-14T14:30:00Z]
"""
from __future__ import annotations

import argparse
import sqlite3
from datetime import datetime, timezone

import numpy as np
import pandas as pd

from modules.data_pipeline import config as cfg
from modules.data_pipeline.windowing import aggregate
from modules.symbols import experiment_symbol_count

EPOCH = pd.Timestamp("1970-01-01", tz="UTC")


def to_ms(ts: pd.Series) -> pd.Series:
    """Chuỗi thời gian -> epoch ms (không phụ thuộc độ phân giải datetime của pandas)."""
    return (pd.to_datetime(ts, utc=True) - EPOCH) // pd.Timedelta(milliseconds=1)


def stats(series: pd.Series) -> dict:
    s = pd.to_numeric(series, errors="coerce").dropna() / 1000.0  # ms -> giây
    if s.empty:
        return {"n": 0}
    return {"n": int(len(s)), "mean": s.mean(), "median": s.median(), "p95": s.quantile(0.95), "max": s.max()}


def late_data_report(raw: pd.DataFrame, agg: pd.DataFrame, window_seconds: int = cfg.WINDOW_SECONDS,
                     watermark_seconds: int = cfg.WATERMARK_SECONDS) -> dict:
    """Thống kê giao dịch đến muộn so với Watermark (P0 III.A).

    Flink SQL loại im lặng bản ghi muộn khỏi Window TVF, nên có hai cách kiểm tra bổ trợ nhau:
      (a) Mô phỏng theo thứ tự đến (ingest_ms): watermark của mã = max(event_ms đã thấy) - WATERMARK_SECONDS.
          Giao dịch bị coi là muộn nếu cửa sổ của nó đã kết thúc <= watermark lúc đến. Đây là ước lượng
          (watermark thật của Flink tính theo partition Kafka, nhỏ hơn hoặc bằng mô phỏng theo mã).
      (b) Đối chiếu: với các cửa sổ đã đóng (window_end trong khoảng Flink đã trả kết quả), số giao dịch
          bị loại = số giao dịch thô - tổng trade_count Flink báo. Đây là số đo trực tiếp, không phụ thuộc mô phỏng.
    """
    out: dict = {"watermark_seconds": watermark_seconds, "window_seconds": window_seconds}
    if raw.empty:
        out["simulated"] = {"n": 0}
        out["reconciliation"] = {"n_raw": 0}
        return out
    wms, win = watermark_seconds * 1000, window_seconds * 1000
    df = raw.sort_values(["ingest_ms", "event_ms"], kind="stable")
    max_event: dict[str, int] = {}
    late_rows = []
    lateness = []
    for sym, ev, ing in zip(df["symbol"], df["event_ms"].astype("int64"), df["ingest_ms"].astype("int64")):
        seen_max = max_event.get(sym)
        if seen_max is not None:
            lateness.append(max(0, seen_max - ev))
            window_end = (ev // win) * win + win
            if window_end <= seen_max - wms:
                late_rows.append((sym, ev, seen_max - ev))
        max_event[sym] = ev if seen_max is None else max(seen_max, ev)
    arr = np.array(lateness, dtype=float) / 1000.0 if lateness else np.array([])
    out["simulated"] = {
        "n": int(len(df)),
        "out_of_order": int((arr > 0).sum()) if arr.size else 0,
        "late_after_watermark": len(late_rows),
        "late_rate": len(late_rows) / len(df) if len(df) else float("nan"),
        "max_lateness_s": float(arr.max()) if arr.size else 0.0,
        "p95_lateness_s": float(np.quantile(arr, 0.95)) if arr.size else 0.0,
        "late_per_symbol": pd.Series([r[0] for r in late_rows], dtype="object").value_counts().to_dict(),
    }
    if agg.empty:
        out["reconciliation"] = {"n_raw": int(len(df))}
        return out
    lo, hi = int(agg["window_end_ms"].min()), int(agg["window_end_ms"].max())
    d = raw.copy()
    d["window_end_ms"] = (d["event_ms"].astype("int64") // win) * win + win
    d = d[(d["window_end_ms"] >= lo) & (d["window_end_ms"] <= hi)]
    raw_cnt = d.groupby(["symbol", "window_end_ms"]).size().rename("n_raw")
    fl_cnt = agg.groupby(["symbol", "window_end_ms"])["trade_count"].sum().rename("n_flink")
    m = pd.concat([raw_cnt, fl_cnt], axis=1).fillna(0)
    diff = (m["n_raw"] - m["n_flink"])
    dropped = int(diff.clip(lower=0).sum())
    total_raw = int(m["n_raw"].sum())
    out["reconciliation"] = {
        "n_raw": total_raw,
        "n_flink": int(m["n_flink"].sum()),
        "dropped_by_flink": dropped,
        "dropped_rate": dropped / total_raw if total_raw else float("nan"),
        "windows_with_drops": int((diff > 0).sum()),
        "windows_flink_exceeds_raw": int((diff < 0).sum()),
    }
    return out


def invalid_records_summary(path=None) -> dict:
    import json
    p = path or cfg.INVALID_LOG
    if not p.exists():
        return {"n": 0, "reasons": {}}
    reasons: dict[str, int] = {}
    n = 0
    for line in p.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            reason = json.loads(line).get("reason", "?")
        except json.JSONDecodeError:
            reason = "dòng log hỏng"
        n += 1
        reasons[reason[:80]] = reasons.get(reason[:80], 0) + 1
    return {"n": n, "reasons": reasons}


def compute_report(raw: pd.DataFrame, agg: pd.DataFrame, window_seconds: int = cfg.WINDOW_SECONDS) -> dict:
    """raw: symbol,event_ms,price,size,ingest_ms. agg: bảng agg_prices (đã có cột window_end_ms)."""
    rep: dict = {"window_seconds": window_seconds}
    wms = window_seconds * 1000
    observed = sorted((set(agg["symbol"]) if "symbol" in agg else set()) | (set(raw["symbol"]) if "symbol" in raw else set()))
    required = experiment_symbol_count()
    rep["symbols"] = {"observed": observed, "n": len(observed), "required": required,
                      "ok": (len(observed) == required) if required else True}
    rep["invalid_records"] = invalid_records_summary()
    rep["provenance"] = provenance_summary(raw, agg)
    rep["late_data"] = late_data_report(raw, agg, window_seconds) if not raw.empty else {}

    # ---- 1. Thông lượng
    if raw.empty:
        rep["throughput"] = {"n": 0}
    else:
        dur = (raw["event_ms"].max() - raw["event_ms"].min()) / 1000.0
        per_sec = raw.groupby(raw["event_ms"] // 1000).size()
        rep["throughput"] = {
            "n": int(len(raw)),
            "duration_s": dur,
            "avg_per_s": len(raw) / dur if dur > 0 else float("nan"),
            "peak_per_s": int(per_sec.max()),
            "per_symbol": raw.groupby("symbol").size().to_dict(),
        }

    # ---- 2. Độ trễ
    if agg.empty:
        rep["latency"] = {}
    else:
        rep["latency"] = {
            "exchange_to_producer": stats(raw["ingest_ms"] - raw["event_ms"]) if not raw.empty else {"n": 0},
            "exchange_to_csv": stats(agg["written_ms"] - agg["last_event_ms"]),
            "after_window_close": stats(agg["written_ms"] - agg["window_end_ms"]),
        }

    # ---- 3 và 4. Đối chiếu và liên tục
    rep["correctness"], rep["continuity"] = {}, {}
    if raw.empty or agg.empty:
        return rep

    ref = pd.DataFrame(aggregate(raw.to_dict("records"), window_seconds))
    lo, hi = int(agg["window_end_ms"].min()), int(agg["window_end_ms"].max())
    ref = ref[(ref["window_end_ms"] >= lo) & (ref["window_end_ms"] <= hi)]  # chỉ xét khoảng Consumer đã chạy

    m = ref.merge(agg, on=["symbol", "window_end_ms"], how="outer", suffixes=("_ref", "_flink"), indicator=True)
    both = m[m["_merge"] == "both"].copy()
    missing = m[m["_merge"] == "left_only"]
    extra = m[m["_merge"] == "right_only"]

    checks = {
        "close": np.isclose(both["close"], both["price"]),
        "open": np.isclose(both["open_ref"], both["open_flink"]),
        "high": np.isclose(both["high_ref"], both["high_flink"]),
        "low": np.isclose(both["low_ref"], both["low_flink"]),
        "volume": both["volume_ref"] == both["volume_flink"],
        "trade_count": both["trade_count_ref"] == both["trade_count_flink"],
    }
    n_both = len(both)
    rep["correctness"] = {
        "windows_compared": n_both,
        "match_rate": {k: (float(v.mean()) if n_both else float("nan")) for k, v in checks.items()},
        "all_match": int(np.logical_and.reduce(list(checks.values())).sum()) if n_both else 0,
        "mismatch_examples": both.loc[~np.logical_and.reduce(list(checks.values()))].head(5)[
            ["symbol", "window_end_ms", "open_ref", "open_flink", "close", "price", "volume_ref", "volume_flink"]
        ].to_dict("records") if n_both else [],
    }

    # Khoảng lặng dài nhất không có giao dịch của từng mã (nguyên nhân hợp lệ của cửa sổ trống)
    quiet = {}
    for sym, g in raw.sort_values("event_ms").groupby("symbol"):
        quiet[sym] = float(g["event_ms"].diff().max() / 1000.0) if len(g) > 1 else float("nan")

    expected = len(ref)
    rep["continuity"] = {
        "range_ms": (lo, hi),
        "windows_with_trades": expected,
        "windows_received": int(len(agg)),
        "windows_missing": int(len(missing)),
        "windows_only_in_flink": int(len(extra)),
        "coverage": float(n_both / expected) if expected else float("nan"),
        "missing_examples": missing[["symbol", "window_end_ms"]].head(5).to_dict("records"),
        "longest_quiet_s": quiet,
    }
    return rep


def _fmt_t(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%SZ")


def render_markdown(rep: dict) -> str:
    out = ["# Kết quả đánh giá pipeline (mục 3.6)", "", f"Cửa sổ: {rep['window_seconds']} giây", ""]

    t = rep.get("throughput", {})
    out += ["## 1. Thông lượng", ""]
    if t.get("n"):
        out += [
            "| Chỉ số | Giá trị |", "|---|---|",
            f"| Tổng giao dịch nhận | {t['n']:,} |",
            f"| Thời gian quan sát | {t['duration_s'] / 60:.1f} phút |",
            f"| Tốc độ trung bình | {t['avg_per_s']:.2f} giao dịch/giây |",
            f"| Đỉnh | {t['peak_per_s']} giao dịch/giây |",
            "", "| Mã | Số giao dịch |", "|---|---|",
            *[f"| {k} | {v:,} |" for k, v in sorted(t["per_symbol"].items())], "",
        ]
    else:
        out += ["Chưa có dữ liệu giao dịch thô (raw_trades.csv).", ""]

    out += ["## 2. Độ trễ (giây)", ""]
    lat = rep.get("latency", {})
    labels = {
        "exchange_to_producer": "Sàn → Producer",
        "exchange_to_csv": "Sàn → SQLite (đầu cuối, tính từ giao dịch cuối cửa sổ)",
        "after_window_close": "Sau khi cửa sổ đóng → ghi SQLite",
    }
    if lat:
        out += ["| Đoạn | n | Trung bình | Trung vị | P95 | Lớn nhất |", "|---|---|---|---|---|---|"]
        for k, label in labels.items():
            s = lat.get(k, {"n": 0})
            if s.get("n"):
                out.append(f"| {label} | {s['n']:,} | {s['mean']:.2f} | {s['median']:.2f} | {s['p95']:.2f} | {s['max']:.2f} |")
            else:
                out.append(f"| {label} | 0 | — | — | — | — |")
        out.append("")
    else:
        out += ["Chưa có kết quả Flink trong SQLite.", ""]

    c = rep.get("correctness", {})
    out += ["## 3. Độ chính xác (Flink so với Python tính lại từ giao dịch thô)", ""]
    if c:
        out += [f"Số cửa sổ so sánh: {c['windows_compared']:,}; khớp hoàn toàn mọi trường: {c['all_match']:,}", "",
                "| Trường | Tỷ lệ khớp |", "|---|---|",
                *[f"| {k} | {v * 100:.2f}% |" for k, v in c["match_rate"].items()], ""]
        if c["mismatch_examples"]:
            out += ["Ví dụ cửa sổ lệch (open, close của Flink lấy theo thứ tự đến; Python lấy theo thời gian sự kiện):", "",
                    "```", *[str(e) for e in c["mismatch_examples"]], "```", ""]
    else:
        out += ["Chưa đủ dữ liệu để so sánh.", ""]

    k = rep.get("continuity", {})
    out += ["## 4. Tính liên tục", ""]
    if k:
        out += [
            "| Chỉ số | Giá trị |", "|---|---|",
            f"| Khoảng quan sát | {_fmt_t(k['range_ms'][0])} → {_fmt_t(k['range_ms'][1])} |",
            f"| Cửa sổ có giao dịch (tính lại) | {k['windows_with_trades']:,} |",
            f"| Cửa sổ Flink đã trả về | {k['windows_received']:,} |",
            f"| Cửa sổ bị mất | {k['windows_missing']:,} |",
            f"| Cửa sổ chỉ có ở Flink | {k['windows_only_in_flink']:,} |",
            f"| Độ phủ | {k['coverage'] * 100:.2f}% |", "",
            "Khoảng lặng dài nhất không có giao dịch (giây):", "", "| Mã | Giây |", "|---|---|",
            *[f"| {s} | {v:.1f} |" for s, v in sorted(k["longest_quiet_s"].items())], "",
            "Phút nào mã không có giao dịch thì Flink không tạo cửa sổ (không phải lỗi).", "",
        ]
    else:
        out += ["Chưa đủ dữ liệu.", ""]

    late = rep.get("late_data", {})
    out += ["## 5. Giao dịch đến muộn so với Watermark", ""]
    if late.get("simulated", {}).get("n"):
        sim, rec = late["simulated"], late.get("reconciliation", {})
        out += [f"Watermark = {late['watermark_seconds']} giây, cửa sổ {late['window_seconds']} giây.", "",
                "| Chỉ số | Giá trị |", "|---|---|",
                f"| Giao dịch thô xét | {sim['n']:,} |",
                f"| Đến sai thứ tự thời gian (ước lượng) | {sim['out_of_order']:,} |",
                f"| Muộn quá Watermark (mô phỏng, ước lượng) | {sim['late_after_watermark']:,} ({sim['late_rate'] * 100:.3f}%) |",
                f"| Độ muộn lớn nhất / P95 (giây) | {sim['max_lateness_s']:.2f} / {sim['p95_lateness_s']:.2f} |"]
        if rec.get("n_flink") is not None:
            out += [f"| Giao dịch thô trong các cửa sổ đã đóng | {rec['n_raw']:,} |",
                    f"| Tổng trade_count Flink báo | {rec['n_flink']:,} |",
                    f"| **Giao dịch bị Flink loại (đo trực tiếp)** | **{rec['dropped_by_flink']:,} ({rec['dropped_rate'] * 100:.3f}%)** |",
                    f"| Số cửa sổ có giao dịch bị loại | {rec['windows_with_drops']:,} |",
                    f"| Cửa sổ Flink nhiều hơn log thô (Producer chưa ghi log?) | {rec['windows_flink_exceeds_raw']:,} |"]
        out += ["", "Giao dịch bị loại ở mốc đầu/cuối khoảng quan sát có thể do Flink khởi động sau Producer "
                "(`latest-offset`); số mô phỏng là ước lượng vì Watermark thật tính theo partition Kafka.", ""]
    else:
        out += ["Chưa có giao dịch thô để thống kê.", ""]

    inv, sy = rep.get("invalid_records", {}), rep.get("symbols", {})
    out += ["## 6. Bản ghi lỗi và số mã cổ phiếu", "",
            f"- Bản ghi lỗi Consumer đã loại (invalid_records.jsonl): {inv.get('n', 0)}"
            + (" — " + "; ".join(f"{k} ×{v}" for k, v in inv.get("reasons", {}).items()) if inv.get("reasons") else ""),
            f"- Mã quan sát được: {', '.join(sy.get('observed', [])) or '—'} ({sy.get('n', 0)} mã; "
            f"yêu cầu {sy.get('required') or 'không ép'}) → "
            + ("ĐẠT" if sy.get("ok") else "KHÔNG ĐẠT: dữ liệu không đúng số mã của thực nghiệm chính thức")]
    pv = rep.get("provenance", {})
    out += [f"- Tập tham chiếu (log thô): {pv.get('reference', '—')}; run_id trong log thô: "
            f"{', '.join(pv.get('raw_run_ids', [])) or '—'}; trong kết quả Flink: {', '.join(pv.get('agg_run_ids', [])) or '—'}",
            f"- Cửa sổ trải qua khởi động lại Producer (run_count > 1; vẫn là MỘT dòng): {pv.get('windows_spanning_restart', 0)}",
            f"- `trade_id` trùng trong log thô (giao dịch bị đếm đôi nếu > 0): {pv.get('duplicate_trade_ids', 0)}", ""]
    return "\n".join(out)


def _csv_set(value: str | None) -> list[str] | None:
    return [x.strip() for x in value.split(",") if x.strip()] if value else None


def load_raw(since_ms: int | None, run_ids: list[str] | None = None, data_source: str | None = "live") -> pd.DataFrame:
    """Đọc log thô (chỉ gồm giao dịch Redpanda đã xác nhận, xem producer.Sink) và lọc theo lần thực nghiệm.

    Log cũ không có cột data_source/run_id được gán 'legacy' (không rõ đã được xác nhận hay chưa) và bị loại khi lọc
    theo `run_ids` hoặc `data_source`.
    """
    if not cfg.RAW_LOG_CSV.exists():
        return pd.DataFrame(columns=cfg.RAW_LOG_COLUMNS)
    # Log thô có thể bị cắt ở dòng cuối nếu Producer bị kill/mất điện: bỏ dòng hỏng/thiếu cột thay vì làm sập báo cáo
    df = pd.read_csv(cfg.RAW_LOG_CSV, on_bad_lines="skip")
    required = cfg.RAW_LOG_COLUMNS if "run_id" in df.columns else ["event_ms", "price", "size", "ingest_ms"]   # log mới: đủ mọi cột
    df = df.dropna(subset=[c for c in required if c in df.columns])
    for col in ("event_ms", "size", "ingest_ms"):
        if col in df.columns:
            df[col] = df[col].astype("int64")
    for col in ("data_source", "run_id"):
        if col not in df:
            df[col] = "legacy"
    for col in ("trade_id", "seq"):             # log cũ chưa có: 0 = không rõ, Python rơi về thứ tự ingest_ms
        if col not in df:
            df[col] = 0
    if since_ms is not None:
        df = df[df["event_ms"] >= since_ms]
    if data_source:
        df = df[df["data_source"] == data_source]
    if run_ids:
        df = df[df["run_id"].isin(run_ids)]
    return df


def load_agg(since_ms: int | None, run_ids: list[str] | None = None, data_source: str | None = "live") -> pd.DataFrame:
    """Đọc kết quả Flink từ SQLite. run_id của một dòng là của giao dịch cuối cửa sổ, nên khi lọc theo lần chạy hãy
    liệt kê MỌI run_id của thực nghiệm (kể cả sau khi Producer khởi động lại) để cửa sổ giáp ranh không bị cắt."""
    if not cfg.SQLITE_PATH.exists():
        return pd.DataFrame()
    with sqlite3.connect(cfg.SQLITE_PATH) as con:
        df = pd.read_sql_query("SELECT * FROM agg_prices", con)
    if df.empty:
        return df
    df["window_end_ms"] = to_ms(df["timestamp"])
    if since_ms is not None:
        df = df[df["window_end_ms"] > since_ms]
    if data_source and "data_source" in df:
        df = df[df["data_source"] == data_source]
    if run_ids and "run_id" in df:
        df = df[df["run_id"].isin(run_ids)]
    return df


def provenance_summary(raw: pd.DataFrame, agg: pd.DataFrame) -> dict:
    """Nguồn gốc dữ liệu đánh giá: những lần chạy nào, có log cũ chưa xác nhận ack không, cửa sổ nào qua restart."""
    raw_runs = sorted(set(raw["run_id"])) if "run_id" in raw and not raw.empty else []
    agg_runs = sorted(set(agg["run_id"])) if "run_id" in agg and not agg.empty else []
    restart_windows = int((agg["run_count"] > 1).sum()) if "run_count" in agg and not agg.empty else 0
    legacy = int((raw["run_id"] == "legacy").sum()) if "run_id" in raw and not raw.empty else 0
    dup_ids = 0
    if not raw.empty and "trade_id" in raw:
        with_id = raw[raw["trade_id"].astype("int64") > 0]
        dup_ids = int(with_id.duplicated(["symbol", "trade_id"]).sum())      # cùng mã giao dịch xuất hiện nhiều lần trong log thô
    return {"duplicate_trade_ids": dup_ids, "raw_run_ids": raw_runs, "agg_run_ids": agg_runs, "windows_spanning_restart": restart_windows,
            "raw_legacy_rows": legacy,
            "reference": "chỉ giao dịch Redpanda đã xác nhận" if raw_runs and not legacy else
                         ("CÓ log cũ chưa xác minh ack" if legacy else "chưa có log thô")}


def main() -> None:
    ap = argparse.ArgumentParser(description="Evaluate pipeline throughput, latency, accuracy and continuity")
    ap.add_argument("--since", help="Only include UTC data after 2026-12-14T14:30:00Z")
    ap.add_argument("--run-id", help="Chỉ lấy các lần chạy Producer này (phân cách dấu phẩy). Liệt kê MỌI run_id của "
                                     "thực nghiệm, kể cả sau khi Producer khởi động lại")
    ap.add_argument("--data-source", default="live", help="Mặc định live; đặt rỗng để không lọc")
    args = ap.parse_args()
    since_ms = int(to_ms(pd.Series([args.since])).iloc[0]) if args.since else None
    run_ids, source = _csv_set(args.run_id), (args.data_source or None)

    rep = compute_report(load_raw(since_ms, run_ids, source), load_agg(since_ms, run_ids, source))
    md = render_markdown(rep)
    cfg.EVAL_REPORT.write_text(md, encoding="utf-8")
    print(md)
    print(f"\nĐã lưu: {cfg.EVAL_REPORT}")


if __name__ == "__main__":
    main()