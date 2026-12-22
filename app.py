"""Điểm khởi chạy duy nhất: streamlit run app.py."""

import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

# Lần đầu chạy: tạo .env để người dùng điền khóa Alpaca.
if not (ROOT / ".env").exists() and (ROOT / ".env.example").exists():
    shutil.copy(ROOT / ".env.example", ROOT / ".env")

import streamlit as st

from modules import theme, ui

st.set_page_config(
    page_title="Phân tích dữ liệu tài chính quy mô lớn",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Điều hướng tuần tự, tách rõ Phần III.A và Phần III.B.
page_overview = st.Page(
    "views/tong_quan.py",
    title="1. Tổng quan hệ thống",
    icon="🖥️",
    default=True,
)
page_prices = st.Page(
    "views/luong_gia.py",
    title="2. III.A · Dữ liệu giá",
    icon="📈",
)
page_sentiment = st.Page(
    "views/cam_xuc.py",
    title="3. III.B · Cảm xúc tin tức",
    icon="📰",
)
page_merge = st.Page(
    "views/doi_chieu.py",
    title="4. III.B · Tích hợp tin & giá",
    icon="🔗",
)

page = st.navigation(
    {
        "Điều phối chung": [page_overview],
        "Phần III.A — Luồng giá": [page_prices],
        "Phần III.B — Tin tức & Tích hợp": [page_sentiment, page_merge],
    }
)


def _set_time_preset(start_str: str, end_str: str) -> None:
    st.session_state["hist_time_start"] = start_str
    st.session_state["hist_time_end"] = end_str


# Thanh bên dùng chung cho cả 4 trang.
with st.sidebar:
    st.markdown(
        '<div class="fbd-sb-brand">Tài chính quy mô lớn</div>'
        '<div class="fbd-sb-title">Hệ thống giá cổ phiếu &amp; cảm xúc tin tức (Phần III)</div>'
        '<div class="fbd-sb-sep"></div>',
        unsafe_allow_html=True,
    )

    mode = st.radio(
        "Chế độ xem",
        ["Trực tiếp", "Lịch sử"],
        horizontal=True,
        key="view_mode",
    )

    if mode == "Trực tiếp":
        st.toggle(
            "Tự động làm mới",
            value=True,
            key="auto",
        )
        st.select_slider(
            "Chu kỳ làm mới (giây)",
            [5, 10, 15, 30, 60],
            value=10,
            key="every",
        )
    else:
        st.radio(
            "Kiểu lọc thời gian (giờ VN)",
            list(ui.HIST_FILTER_MODES),
            format_func=ui.HIST_FILTER_MODES.get,
            key="hist_filter_mode",
        )
        filter_mode = ui.hist_filter_mode()

        if filter_mode in ("date", "datetime"):
            _, max_d = ui.available_date_bounds()
            st.session_state.setdefault("hist_start", max_d)
            st.session_state.setdefault("hist_end", max_d)
            st.date_input("Từ ngày", key="hist_start")
            st.date_input("Đến ngày", key="hist_end")

        if filter_mode in ("time", "datetime"):
            st.session_state.setdefault("hist_time_start", "00:00:00")
            st.session_state.setdefault("hist_time_end", "23:59:59")
            t1, t2 = st.columns(2)
            t1.text_input("Từ giờ (HH:MM:SS)", key="hist_time_start", placeholder="21:30:00")
            t2.text_input("Đến giờ (HH:MM:SS)", key="hist_time_end", placeholder="04:00:00")
            p1, p2 = st.columns(2)
            p1.button(
                "Phiên Mỹ",
                width="stretch",
                on_click=_set_time_preset,
                args=("21:30:00", "04:00:00"),
                help="21:30:00 – 04:00:00 giờ VN (hỗ trợ lọc qua đêm)",
            )
            p2.button(
                "Cả ngày",
                width="stretch",
                on_click=_set_time_preset,
                args=("00:00:00", "23:59:59"),
            )

        ok_hist, err_hist = ui.historical_config_valid()
        if not ok_hist:
            st.error(err_hist)
        else:
            st.caption(
                f"Đang xem báo cáo: **{ui.range_label()}**. "
                "Chế độ Lịch sử không tự làm mới."
            )
            st.caption(
                "Tin tức lọc theo thời điểm công bố (`published_at`). "
                "Dữ liệu phát lại và bản thử nghiệm đã được loại bỏ hoàn toàn."
            )

    st.markdown('<div class="fbd-sb-sep"></div>', unsafe_allow_html=True)

    with st.expander("Nguồn dữ liệu & tính xác thực"):
        st.caption(
            "Dữ liệu giá chỉ sử dụng luồng giao dịch thực từ Alpaca (IEX)."
        )
        st.caption(
            "Dữ liệu phát lại (Replay) chỉ phục vụ kiểm thử Redpanda/Flink, "
            "không bao giờ trộn vào kết quả phân tích."
        )
        st.caption(
            "Tin tức từ Alpaca News / Yahoo Finance RSS, phân tích bằng mô hình "
            "FinBERT (ProsusAI/finbert) trên văn bản tiếng Anh."
        )

# Áp dụng giao diện thống nhất theo chế độ đang chọn.
theme.inject_css(historical=ui.is_historical())

if ui.is_historical():
    ok_hist, err_hist = ui.historical_config_valid()
    if not ok_hist:
        st.error(err_hist)
        st.stop()

# Chỉ cho phép vào các trang phân tích khi đã có mã cổ phiếu.
if page is not page_overview and not ui.symbols():
    theme.empty_state(
        "Chưa cấu hình mã cổ phiếu",
        "Hãy mở trang 1. Tổng quan hệ thống, chọn danh sách mã theo dõi và bấm Lưu danh sách mã.",
    )
    st.stop()

page.run()