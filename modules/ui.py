
"""Hàm dùng chung cho 4 trang:
tải dữ liệu theo các mã đã lưu, chỉ dùng giá Live,
lọc theo chế độ Live / Historical, chuyển múi giờ và tự làm mới.
"""

from datetime import date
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


def today_vn() -> date:
    """Ngày hiện tại theo múi giờ Việt Nam."""
    return pd.Timestamp.now(tz=TZ).date()


def vn_date_range_to_utc(
    start_date: date,
    end_date: date,
) -> tuple[pd.Timestamp, pd.Timestamp]:
    """Chuyển khoảng ngày Việt Nam [start_date, end_date] sang nửa mở UTC [start_utc, end_utc)."""
    if start_date > end_date:
        raise ValueError("Ngày bắt đầu không được lớn hơn ngày kết thúc.")

    start_utc = pd.Timestamp(start_date).tz_localize(TZ).tz_convert("UTC")
    end_utc = (
        (pd.Timestamp(end_date) + pd.Timedelta(days=1))
        .tz_localize(TZ)
        .tz_convert("UTC")
    )
    return start_utc, end_utc


def iso_utc(ts: str | pd.Timestamp) -> str:
    """Định dạng timestamp sang chuỗi ISO UTC YYYY-MM-DDTHH:MM:SSZ."""
    stamp = pd.Timestamp(ts)
    if stamp.tzinfo is None:
        stamp = stamp.tz_localize("UTC")
    else:
        stamp = stamp.tz_convert("UTC")
    return stamp.strftime("%Y-%m-%dT%H:%M:%SZ")


def is_historical() -> bool:
    """True khi người dùng chọn chế độ Historical trên thanh bên."""
    return st.session_state.get("view_mode") == "Historical"


def selected_date_range() -> tuple[date, date] | None:
    """Trả về cặp (start_date, end_date) giờ VN khi ở Historical, ngược lại None."""
    if not is_historical():
        return None
    start_date = st.session_state.get("hist_start")
    end_date = st.session_state.get("hist_end")
    if isinstance(start_date, date) and isinstance(end_date, date) and start_date <= end_date:
        return start_date, end_date
    return None


def selected_utc_bounds() -> tuple[pd.Timestamp, pd.Timestamp] | None:
    """Trả về khoảng UTC nửa mở [start_utc, end_utc) theo chế độ Historical."""
    rng = selected_date_range()
    if rng is None:
        return None
    return vn_date_range_to_utc(*rng)


def range_label() -> str:
    """Nhãn khoảng ngày giờ VN để hiển thị trên giao diện."""
    rng = selected_date_range()
    if rng is None:
        return ""
    start_date, end_date = rng
    if start_date == end_date:
        return start_date.strftime("%d/%m/%Y")
    return f"{start_date.strftime('%d/%m/%Y')} – {end_date.strftime('%d/%m/%Y')}"


def range_slug() -> str:
    """Chuỗi ngày an toàn cho tên file CSV tải về ở chế độ Historical."""
    rng = selected_date_range()
    if rng is None:
        return ""
    start_date, end_date = rng
    if start_date == end_date:
        return start_date.strftime("%Y%m%d")
    return f"{start_date.strftime('%Y%m%d')}_{end_date.strftime('%Y%m%d')}"


def available_date_bounds() -> tuple[date, date]:
    """Lấy ngày nhỏ nhất và lớn nhất (giờ VN) có trong SQLite Live / FinBERT."""
    dates: list[date] = []

    if acfg.SQLITE_PATH.exists():
        try:
            with sqlite3.connect(acfg.SQLITE_PATH, timeout=5) as con:
                cols = {row[1] for row in con.execute("PRAGMA table_info(agg_prices)")}
                if "data_source" in cols:
                    row = con.execute(
                        "SELECT MIN(timestamp), MAX(timestamp) FROM agg_prices "
                        "WHERE LOWER(TRIM(data_source)) = 'live'"
                    ).fetchone()
                    for raw in row or ():
                        ts = pd.to_datetime(raw, utc=True, errors="coerce")
                        if pd.notna(ts):
                            dates.append(ts.tz_convert(TZ).date())
        except sqlite3.Error:
            pass

    if ncfg.NEWS_DB.exists():
        try:
            with sqlite3.connect(ncfg.NEWS_DB, timeout=5) as con:
                row = con.execute(
                    "SELECT MIN(published_at), MAX(published_at) FROM news_scored "
                    "WHERE model = 'finbert' AND (provider IS NULL OR provider != 'demo')"
                ).fetchone()
                for raw in row or ():
                    ts = pd.to_datetime(raw, utc=True, errors="coerce")
                    if pd.notna(ts):
                        dates.append(ts.tz_convert(TZ).date())
        except sqlite3.Error:
            pass

    if not dates:
        today = today_vn()
        return today, today
    return min(dates), max(dates)


def _coerce_utc(value: str | pd.Timestamp | None) -> pd.Timestamp | None:
    if value is None:
        return None
    ts = pd.to_datetime(value, utc=True, errors="coerce")
    return ts if pd.notna(ts) else None


def load_prices(
    start_utc: str | pd.Timestamp | None = None,
    end_utc: str | pd.Timestamp | None = None,
    *,
    use_mode: bool = True,
) -> pd.DataFrame:
    """
    Chỉ tải dữ liệu giá Live từ Alpaca đã được Flink tổng hợp
    và Consumer lưu vào SQLite.

    Khi ở chế độ Historical (và `use_mode=True`), tự lọc theo khoảng UTC
    nửa mở [start_utc, end_utc) ứng với ngày Việt Nam đã chọn.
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

    if use_mode and start_utc is None and end_utc is None:
        bounds = selected_utc_bounds()
        if bounds is not None:
            start_utc, end_utc = bounds

    start_ts = _coerce_utc(start_utc)
    end_ts = _coerce_utc(end_utc)

    try:
        with sqlite3.connect(acfg.SQLITE_PATH, timeout=5) as con:
            cols = {row[1] for row in con.execute("PRAGMA table_info(agg_prices)")}
            if not cols:
                return empty
            # Không xác định nguồn dữ liệu thì không coi là Live.
            if "data_source" not in cols:
                st.warning(
                    "Bảng dữ liệu giá chưa có trường data_source. "
                    "Không thể xác minh nguồn dữ liệu Live nên tạm thời "
                    "không hiển thị các bản ghi này."
                )
                return empty

            clauses = ["LOWER(TRIM(data_source)) = 'live'"]
            args: list[str] = []
            if start_ts is not None:
                # Nới biên ±1 ngày ở SQL để không sót chuỗi ISO có offset (+00:00, +07:00) hoặc dấu cách.
                clauses.append("timestamp >= ?")
                args.append(iso_utc(start_ts - pd.Timedelta(days=1)))
            if end_ts is not None:
                clauses.append("timestamp < ?")
                args.append(iso_utc(end_ts + pd.Timedelta(days=1)))

            query = f"SELECT * FROM agg_prices WHERE {' AND '.join(clauses)}"
            df = pd.read_sql_query(query, con, params=tuple(args))

    except (sqlite3.Error, pd.errors.DatabaseError) as exc:
        st.error(f"Không đọc được dữ liệu giá: {exc}")
        return empty

    if df.empty:
        return empty

    # Kiểm tra lại phía pandas để an toàn với các định dạng ISO UTC khác nhau.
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
        format="ISO8601",
        utc=True,
        errors="coerce",
    )

    df = df[
        df["symbol"].isin(symbols())
    ].dropna(subset=["timestamp"])

    if start_ts is not None:
        df = df[df["timestamp"] >= start_ts]
    if end_ts is not None:
        df = df[df["timestamp"] < end_ts]

    return (
        df.drop_duplicates(
            ["symbol", "timestamp"],
            keep="last",
        )
        .sort_values("timestamp")
        .reset_index(drop=True)
    )


def load_news(
    start_utc: str | pd.Timestamp | None = None,
    end_utc: str | pd.Timestamp | None = None,
    *,
    use_mode: bool = True,
    time_col: str = "published_at",
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Trả về:
    - Tin có nội dung liên quan đến doanh nghiệp.
    - Tin chỉ được nguồn dữ liệu gắn mã cổ phiếu.

    Khi ở chế độ Historical (và `use_mode=True`), cả hai nhóm đều được lọc
    theo `time_col` (mặc định `published_at`) trong khoảng UTC nửa mở [start_utc, end_utc).
    Dashboard chính chỉ sử dụng kết quả FinBERT và loại dữ liệu demo.
    """

    if use_mode and start_utc is None and end_utc is None:
        bounds = selected_utc_bounds()
        if bounds is not None:
            start_utc, end_utc = bounds

    start_ts = _coerce_utc(start_utc)
    end_ts = _coerce_utc(end_utc)

    df = storage.load(
        model="finbert",
        since=iso_utc(start_ts) if start_ts is not None else None,
        until=iso_utc(end_ts) if end_ts is not None else None,
        time_col=time_col,
    )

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
    """Tự làm mới ở chế độ Live; chế độ Historical không tự làm mới."""

    if is_historical():
        render()
        return

    every = (
        st.session_state.get("every", 10)
        if st.session_state.get("auto", True)
        else None
    )

    st.fragment(run_every=every)(render)()
