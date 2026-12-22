"""Hàm dùng chung cho 4 trang: tải dữ liệu theo các mã đã lưu, múi giờ, nhãn tiếng Việt, tự làm mới."""
import sqlite3

import pandas as pd
import streamlit as st

from modules.data_pipeline import config as acfg
from modules.sentiment import config as ncfg, storage

TZ = "Asia/Ho_Chi_Minh"
LABELS = {"positive": "Tích cực", "neutral": "Trung tính", "negative": "Tiêu cực"}
COLORS = {"positive": "#15803d", "neutral": "#8a8f98", "negative": "#dc2626"}


def symbols() -> list[str]:
    ncfg.refresh_symbols()
    return acfg.refresh_symbols()


def vn_time(series):
    return series.dt.tz_convert(TZ).dt.tz_localize(None)


def vn_text(ms) -> str:
    return pd.Timestamp(ms, unit="ms", tz="UTC").tz_convert(TZ).strftime("%H:%M:%S %d/%m") if ms else "Chưa có"


def load_prices(source: str | None = None) -> pd.DataFrame:
    """Cửa sổ 1 phút do Flink tổng hợp, chỉ lấy các mã đã lưu."""
    source = source or st.session_state.get("source", "live")
    empty = pd.DataFrame(columns=["symbol", "timestamp", "price", "volume"])
    if not acfg.SQLITE_PATH.exists():
        return empty
    try:
        with sqlite3.connect(acfg.SQLITE_PATH, timeout=5) as con:
            df = pd.read_sql_query("SELECT * FROM agg_prices", con)
    except (sqlite3.Error, pd.errors.DatabaseError) as exc:
        st.error(f"Không đọc được dữ liệu giá: {exc}")
        return empty
    if "data_source" in df:
        df = df[df["data_source"] == source]
    df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
    df = df[df["symbol"].isin(symbols())].dropna(subset=["timestamp"])
    return df.drop_duplicates(["symbol", "timestamp"], keep="last").sort_values("timestamp")


def load_news() -> tuple[pd.DataFrame, pd.DataFrame]:
    """(tin liên quan, tin chỉ được gắn mã). Chỉ dùng kết quả FinBERT của các mã đã lưu."""
    df = storage.load(model="finbert")
    if df.empty:
        return df, df
    df = df[df["symbol"].isin(symbols()) & (df["provider"] != "demo")]
    return df[df["relevance"] != "tag"], df[df["relevance"] == "tag"]


def live(render) -> None:
    """Chạy `render` và tự làm mới theo cài đặt ở thanh bên."""
    every = st.session_state.get("every", 10) if st.session_state.get("auto", True) else None
    st.fragment(run_every=every)(render)()
