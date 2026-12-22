
"""Hàm dùng chung cho 4 trang:
tải dữ liệu theo các mã đã lưu, chỉ dùng giá Live,
chuyển múi giờ và tự làm mới.
"""

import sqlite3

import pandas as pd
import streamlit as st

from modules.data_pipeline import config as acfg
from modules.sentiment import config as ncfg, storage


TZ = "Asia/Ho_Chi_Minh"

LABELS = {
    "positive": "Tích cực",
    "neutral": "Trung tính",
    "negative": "Tiêu cực",
}

COLORS = {
    "positive": "#15803d",
    "neutral": "#8a8f98",
    "negative": "#dc2626",
}


def symbols() -> list[str]:
    """Lấy danh sách mã cổ phiếu đã được lưu."""
    ncfg.refresh_symbols()
    return acfg.refresh_symbols()


def vn_time(series):
    """Chuyển chuỗi thời gian UTC sang giờ Việt Nam."""
    return series.dt.tz_convert(TZ).dt.tz_localize(None)


def vn_text(ms) -> str:
    """Định dạng timestamp milliseconds theo giờ Việt Nam."""
    if not ms:
        return "Chưa có"

    return (
        pd.Timestamp(ms, unit="ms", tz="UTC")
        .tz_convert(TZ)
        .strftime("%H:%M:%S %d/%m")
    )


def load_prices() -> pd.DataFrame:
    """
    Chỉ tải dữ liệu giá Live từ Alpaca đã được Flink tổng hợp
    và Consumer lưu vào SQLite.

    Không trộn dữ liệu Replay hoặc dữ liệu cũ vào Dashboard.
    """

    empty = pd.DataFrame(
        columns=[
            "symbol",
            "timestamp",
            "price",
            "volume",
        ]
    )

    if not acfg.SQLITE_PATH.exists():
        return empty

    try:
        with sqlite3.connect(acfg.SQLITE_PATH, timeout=5) as con:
            df = pd.read_sql_query(
                "SELECT * FROM agg_prices",
                con,
            )

    except (sqlite3.Error, pd.errors.DatabaseError) as exc:
        st.error(f"Không đọc được dữ liệu giá: {exc}")
        return empty

    if df.empty:
        return empty

    # Không xác định nguồn dữ liệu thì không coi là Live.
    if "data_source" not in df.columns:
        st.warning(
            "Bảng dữ liệu giá chưa có trường data_source. "
            "Không thể xác minh nguồn dữ liệu Live nên tạm thời "
            "không hiển thị các bản ghi này."
        )
        return empty

    # Chỉ giữ dữ liệu giao dịch trực tiếp.
    df = df[
        df["data_source"]
        .astype(str)
        .str.strip()
        .str.lower()
        .eq("live")
    ].copy()

    if df.empty:
        return empty

    df["timestamp"] = pd.to_datetime(
        df["timestamp"],
        utc=True,
        errors="coerce",
    )

    df = df[
        df["symbol"].isin(symbols())
    ].dropna(subset=["timestamp"])

    return (
        df.drop_duplicates(
            ["symbol", "timestamp"],
            keep="last",
        )
        .sort_values("timestamp")
        .reset_index(drop=True)
    )


def load_news() -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Trả về:
    - Tin có nội dung liên quan đến doanh nghiệp.
    - Tin chỉ được nguồn dữ liệu gắn mã cổ phiếu.

    Dashboard chính chỉ sử dụng kết quả FinBERT.
    """

    df = storage.load(model="finbert")

    if df.empty:
        return df, df

    df = df[
        df["symbol"].isin(symbols())
        & (df["provider"] != "demo")
    ].copy()

    related = df[df["relevance"] != "tag"].copy()
    tag_only = df[df["relevance"] == "tag"].copy()

    return related, tag_only


def live(render) -> None:
    """Tự làm mới nội dung theo cài đặt ở thanh bên."""

    every = (
        st.session_state.get("every", 10)
        if st.session_state.get("auto", True)
        else None
    )

    st.fragment(run_every=every)(render)()
