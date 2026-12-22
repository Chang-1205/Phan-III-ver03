"""Hàm dùng chung cho 4 trang:
tải dữ liệu theo các mã đã lưu, chỉ dùng giá Live,
lọc theo chế độ Trực tiếp (Live) / Lịch sử (Historical — hỗ trợ ngày, giờ:phút:giây hoặc cả hai),
chuyển múi giờ Việt Nam và tự làm mới.
"""

from datetime import date, time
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
    "positive": "#059669",
    "neutral": "#64748B",
    "negative": "#DC2626",
}

HIST_FILTER_MODES = {
    "date": "Theo ngày",
    "time": "Theo giờ:phút:giây",
    "datetime": "Cả ngày và giờ:phút:giây",
}

# Bộ mã cổ phiếu gợi ý (thanh khoản IEX cao, tin tức thường xuyên, đủ alias mặc định).
RECOMMENDED_SYMBOLS = ["AAPL", "MSFT", "NVDA", "TSLA", "AMZN"]
ALT_SYMBOLS_WITH_META = ["META", "MSFT", "NVDA", "TSLA", "AMZN"]
ALT_SYMBOLS_WITH_GOOGL = ["GOOGL", "MSFT", "NVDA", "TSLA", "AMZN"]


def symbols() -> list[str]:
    """Lấy danh sách mã cổ phiếu đã được lưu."""
    ncfg.refresh_symbols()
    return acfg.refresh_symbols()


def vn_time(series):
    """Chuyển chuỗi thời gian UTC sang giờ Việt Nam (naive để vẽ biểu đồ)."""
    return series.dt.tz_convert(TZ).dt.tz_localize(None)


def vn_text(ms) -> str:
    """Định dạng timestamp milliseconds theo giờ Việt Nam."""
    if not ms:
        return "Chưa có"

    return (
        pd.Timestamp(ms, unit="ms", tz="UTC")
        .tz_convert(TZ)
        .strftime("%H:%M:%S %d/%m/%Y")
    )


def vn_short(ms) -> str:
    """Định dạng ngắn gọn timestamp milliseconds theo giờ Việt Nam."""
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


def parse_time_hms(value: str | time | None) -> time | None:
    """Phân tích chuỗi giờ dạng HH:MM:SS hoặc HH:MM (giờ VN)."""
    if isinstance(value, time):
        return value.replace(tzinfo=None, microsecond=0)
    if value is None:
        return None
    raw = str(value).strip()
    if not raw:
        return None
    parts = raw.split(":")
    if len(parts) not in (2, 3):
        return None
    try:
        h = int(parts[0])
        m = int(parts[1])
        s = int(parts[2]) if len(parts) == 3 else 0
        return time(hour=h, minute=m, second=s)
    except ValueError:
        return None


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


def vn_datetime_range_to_utc(
    start_date: date,
    start_time: time,
    end_date: date,
    end_time: time,
) -> tuple[pd.Timestamp, pd.Timestamp]:
    """Chuyển khoảng [ngày+giờ bắt đầu, ngày+giờ kết thúc] giờ VN (bao gồm cả giây cuối) sang nửa mở UTC."""
    start_local = pd.Timestamp.combine(start_date, start_time)
    end_local = pd.Timestamp.combine(end_date, end_time)
    if start_local > end_local:
        raise ValueError("Thời điểm bắt đầu không được sau thời điểm kết thúc.")
    start_utc = start_local.tz_localize(TZ).tz_convert("UTC")
    end_utc = (end_local + pd.Timedelta(seconds=1)).tz_localize(TZ).tz_convert("UTC")
    return start_utc, end_utc


def filter_time_of_day(series_utc: pd.Series, start_t: time, end_t: time) -> pd.Series:
    """Lọc chuỗi timestamp UTC theo khung giờ địa phương Việt Nam [start_t, end_t].

    Hỗ trợ cả khung trong ngày (ví dụ 09:00:00 → 17:00:00) và khung qua đêm
    (ví dụ phiên Mỹ 21:30:00 → 04:00:00 khi start_t > end_t).
    """
    if series_utc.empty:
        return pd.Series(dtype=bool, index=series_utc.index)
    local_t = series_utc.dt.tz_convert(TZ).dt.time
    s_sec = start_t.hour * 3600 + start_t.minute * 60 + start_t.second
    e_sec = end_t.hour * 3600 + end_t.minute * 60 + end_t.second
    secs = local_t.map(lambda t: t.hour * 3600 + t.minute * 60 + t.second)
    if s_sec <= e_sec:
        return (secs >= s_sec) & (secs <= e_sec)
    # Khung giờ qua đêm (qua 00:00 giờ VN)
    return (secs >= s_sec) | (secs <= e_sec)


def iso_utc(ts: str | pd.Timestamp) -> str:
    """Định dạng timestamp sang chuỗi ISO UTC YYYY-MM-DDTHH:MM:SSZ."""
    stamp = pd.Timestamp(ts)
    if stamp.tzinfo is None:
        stamp = stamp.tz_localize("UTC")
    else:
        stamp = stamp.tz_convert("UTC")
    return stamp.strftime("%Y-%m-%dT%H:%M:%SZ")


def is_historical() -> bool:
    """True khi người dùng chọn chế độ Lịch sử (Historical) trên thanh bên."""
    return st.session_state.get("view_mode") in ("Historical", "Lịch sử")


def hist_filter_mode() -> str:
    """Trả về kiểu lọc lịch sử: 'date' | 'time' | 'datetime'."""
    mode = st.session_state.get("hist_filter_mode", "date")
    return mode if mode in HIST_FILTER_MODES else "date"


def selected_date_range() -> tuple[date, date] | None:
    """Trả về cặp (start_date, end_date) giờ VN khi lọc theo ngày/ngày+giờ ở Lịch sử, ngược lại None."""
    if not is_historical():
        return None
    if hist_filter_mode() == "time":
        return None
    start_date = st.session_state.get("hist_start")
    end_date = st.session_state.get("hist_end")
    if isinstance(start_date, date) and isinstance(end_date, date) and start_date <= end_date:
        return start_date, end_date
    return None


def selected_time_window() -> tuple[time, time] | None:
    """Trả về (start_t, end_t) giờ VN khi lọc theo khung giờ trong ngày ở chế độ Lịch sử."""
    if not is_historical() or hist_filter_mode() != "time":
        return None
    st_t = parse_time_hms(st.session_state.get("hist_time_start", "00:00:00"))
    en_t = parse_time_hms(st.session_state.get("hist_time_end", "23:59:59"))
    if st_t is None or en_t is None:
        return None
    return st_t, en_t


def selected_datetime_range() -> tuple[date, time, date, time] | None:
    """Trả về (start_date, start_time, end_date, end_time) khi lọc cả ngày và giờ:phút:giây."""
    if not is_historical() or hist_filter_mode() != "datetime":
        return None
    start_date = st.session_state.get("hist_start")
    end_date = st.session_state.get("hist_end")
    st_t = parse_time_hms(st.session_state.get("hist_time_start", "00:00:00"))
    en_t = parse_time_hms(st.session_state.get("hist_time_end", "23:59:59"))
    if not (isinstance(start_date, date) and isinstance(end_date, date) and st_t is not None and en_t is not None):
        return None
    if pd.Timestamp.combine(start_date, st_t) > pd.Timestamp.combine(end_date, en_t):
        return None
    return start_date, st_t, end_date, en_t


def historical_config_valid() -> tuple[bool, str]:
    """Kiểm tra tính hợp lệ của bộ lọc lịch sử hiện tại."""
    if not is_historical():
        return True, ""
    mode = hist_filter_mode()
    if mode == "date":
        if selected_date_range() is None:
            return False, "Khoảng ngày chưa hợp lệ. Hãy chọn ngày bắt đầu nhỏ hơn hoặc bằng ngày kết thúc."
        return True, ""
    if mode == "time":
        if selected_time_window() is None:
            return False, "Định dạng giờ chưa hợp lệ. Dùng định dạng HH:MM:SS (ví dụ 21:30:00)."
        return True, ""
    # datetime
    st_t = parse_time_hms(st.session_state.get("hist_time_start", "00:00:00"))
    en_t = parse_time_hms(st.session_state.get("hist_time_end", "23:59:59"))
    if st_t is None or en_t is None:
        return False, "Định dạng giờ chưa hợp lệ. Dùng định dạng HH:MM:SS (ví dụ 21:30:00)."
    if selected_datetime_range() is None:
        return False, "Thời điểm bắt đầu phải trước hoặc bằng thời điểm kết thúc."
    return True, ""


def selected_utc_bounds() -> tuple[pd.Timestamp, pd.Timestamp] | None:
    """Trả về khoảng UTC nửa mở [start_utc, end_utc) theo chế độ Lịch sử."""
    if not is_historical():
        return None
    mode = hist_filter_mode()
    if mode == "time":
        return None
    if mode == "datetime":
        dt_rng = selected_datetime_range()
        if dt_rng is None:
            return None
        return vn_datetime_range_to_utc(*dt_rng)
    rng = selected_date_range()
    if rng is None:
        return None
    return vn_date_range_to_utc(*rng)


def range_label() -> str:
    """Nhãn khoảng thời gian giờ VN để hiển thị trên giao diện."""
    if not is_historical():
        return ""
    mode = hist_filter_mode()
    if mode == "time":
        tw = selected_time_window()
        if tw is None:
            return ""
        s_str, e_str = tw[0].strftime("%H:%M:%S"), tw[1].strftime("%H:%M:%S")
        suffix = " (qua đêm)" if tw[0] > tw[1] else ""
        return f"Khung giờ {s_str} – {e_str}{suffix} (giờ VN)"
    if mode == "datetime":
        dt_rng = selected_datetime_range()
        if dt_rng is None:
            return ""
        sd, st_t, ed, en_t = dt_rng
        return (
            f"{sd.strftime('%d/%m/%Y')} {st_t.strftime('%H:%M:%S')} – "
            f"{ed.strftime('%d/%m/%Y')} {en_t.strftime('%H:%M:%S')}"
        )
    rng = selected_date_range()
    if rng is None:
        return ""
    start_date, end_date = rng
    if start_date == end_date:
        return start_date.strftime("%d/%m/%Y")
    return f"{start_date.strftime('%d/%m/%Y')} – {end_date.strftime('%d/%m/%Y')}"


def range_slug() -> str:
    """Chuỗi ngày/giờ an toàn cho tên file CSV tải về ở chế độ Lịch sử."""
    if not is_historical():
        return ""
    mode = hist_filter_mode()
    if mode == "time":
        tw = selected_time_window()
        if tw is None:
            return ""
        return f"gio_{tw[0].strftime('%H%M%S')}_{tw[1].strftime('%H%M%S')}"
    if mode == "datetime":
        dt_rng = selected_datetime_range()
        if dt_rng is None:
            return ""
        sd, st_t, ed, en_t = dt_rng
        return (
            f"{sd.strftime('%Y%m%d')}_{st_t.strftime('%H%M%S')}_"
            f"{ed.strftime('%Y%m%d')}_{en_t.strftime('%H%M%S')}"
        )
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

    Khi ở chế độ Lịch sử (`use_mode=True`), tự lọc theo ngày, khung giờ
    hoặc cả ngày + giờ:phút:giây (giờ VN) đã chọn.
    Không trộn dữ liệu Replay hoặc dữ liệu cũ vào bảng điều khiển.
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
                    "Bảng dữ liệu giá chưa có trường nguồn dữ liệu (`data_source`). "
                    "Không thể xác minh dữ liệu trực tiếp nên tạm thời ẩn các bản ghi này."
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

    if use_mode and is_historical() and hist_filter_mode() == "time":
        tw = selected_time_window()
        if tw is None:
            return empty
        df = df[filter_time_of_day(df["timestamp"], tw[0], tw[1])]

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

    Khi ở chế độ Lịch sử (`use_mode=True`), cả hai nhóm đều được lọc theo
    ngày, khung giờ hoặc cả ngày + giờ:phút:giây (giờ VN) trên `time_col`.
    Chỉ sử dụng kết quả FinBERT và loại bỏ hoàn toàn dữ liệu demo.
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

    if use_mode and is_historical() and hist_filter_mode() == "time" and not df.empty:
        tw = selected_time_window()
        if tw is None:
            empty = df.iloc[0:0].copy()
            return empty, empty
        df = df[filter_time_of_day(df[time_col], tw[0], tw[1])].copy()

    related = df[df["relevance"] != "tag"].copy()
    tag_only = df[df["relevance"] == "tag"].copy()

    return related, tag_only


def apply_historical_filters(
    df: pd.DataFrame,
    col: str,
) -> pd.DataFrame:
    """Lọc DataFrame đã tải sẵn theo bộ lọc Lịch sử hiện tại (tránh truy vấn DB lặp lại)."""
    if df.empty or col not in df.columns or not is_historical():
        return df
    bounds = selected_utc_bounds()
    out = df
    if bounds is not None:
        start_utc, end_utc = bounds
        out = out[(out[col] >= start_utc) & (out[col] < end_utc)].copy()
    if hist_filter_mode() == "time":
        tw = selected_time_window()
        if tw is None:
            return out.iloc[0:0].copy()
        out = out[filter_time_of_day(out[col], tw[0], tw[1])].copy()
    return out


def live(render) -> None:
    """Tự làm mới ở chế độ Trực tiếp; chế độ Lịch sử không tự làm mới."""

    if is_historical():
        render()
        return

    every = (
        st.session_state.get("every", 10)
        if st.session_state.get("auto", True)
        else None
    )

    st.fragment(run_every=every)(render)()
