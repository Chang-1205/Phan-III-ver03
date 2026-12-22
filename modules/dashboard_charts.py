"""Dữ liệu cho các biểu đồ vận hành của trang III.A (tách khỏi Streamlit để kiểm thử được)."""
from __future__ import annotations

import pandas as pd


def latency_throughput(ohlc: pd.DataFrame) -> pd.DataFrame:
    """Gom theo thời điểm kết thúc cửa sổ: độ trễ trung vị / lớn nhất (giây) và thông lượng (giao dịch trong cửa sổ).

    - latency_sql_s  : từ giao dịch cuối của cửa sổ trên sàn tới lúc Consumer ghi SQLite (written_ms - last_event_ms)
    - latency_flink_s: từ lúc Producer nhận giao dịch cuối tới lúc ghi SQLite (written_ms - last_ingest_ms)
    Dòng thiếu mốc thời gian (dữ liệu cũ) bị bỏ qua. Trả về DataFrame rỗng nếu không có dữ liệu dùng được.
    """
    need = {"timestamp", "written_ms", "last_event_ms", "last_ingest_ms", "trade_count"}
    if ohlc is None or ohlc.empty or not need <= set(ohlc.columns):
        return pd.DataFrame(columns=["timestamp", "latency_sql_s", "latency_sql_max_s", "latency_flink_s", "trades", "windows"])
    d = ohlc.dropna(subset=list(need)).copy()
    d = d[(d["written_ms"] > 0) & (d["last_event_ms"] > 0)]
    if d.empty:
        return latency_throughput(pd.DataFrame())
    d["latency_sql_s"] = (d["written_ms"] - d["last_event_ms"]) / 1000.0
    d["latency_flink_s"] = (d["written_ms"] - d["last_ingest_ms"]) / 1000.0
    g = d.groupby("timestamp").agg(latency_sql_s=("latency_sql_s", "median"), latency_sql_max_s=("latency_sql_s", "max"),
                                   latency_flink_s=("latency_flink_s", "median"), trades=("trade_count", "sum"),
                                   windows=("symbol", "count") if "symbol" in d else ("trade_count", "count"))
    return g.reset_index().sort_values("timestamp")


def accuracy_frame(report: dict) -> pd.DataFrame:
    """Tỷ lệ khớp (%) từng trường giữa Flink và đáp án Python, từ báo cáo evaluate_pipeline.compute_report."""
    rates = (report.get("correctness") or {}).get("match_rate") or {}
    return pd.DataFrame({"truong": list(rates), "ty_le_khop_%": [100 * v for v in rates.values()]})


def headline_metrics(report: dict) -> dict:
    """Các số liệu tóm tắt cho thẻ chỉ số: độ phủ, độ khớp trọn vẹn, P95 độ trễ, tỷ lệ giao dịch muộn bị Flink loại."""
    cor, cont = report.get("correctness") or {}, report.get("continuity") or {}
    lat = (report.get("latency") or {}).get("exchange_to_csv") or {}
    rec = (report.get("late_data") or {}).get("reconciliation") or {}
    n = cor.get("windows_compared") or 0
    return {"windows_compared": n,
            "all_fields_match_pct": (100 * cor.get("all_match", 0) / n) if n else float("nan"),
            "coverage_pct": 100 * cont["coverage"] if "coverage" in cont else float("nan"),
            "p95_latency_s": lat.get("p95", float("nan")),
            "late_drop_pct": 100 * rec["dropped_rate"] if "dropped_rate" in rec else float("nan")}
