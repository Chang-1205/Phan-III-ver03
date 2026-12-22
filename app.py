"""Điểm khởi chạy duy nhất: streamlit run app.py."""

import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

# Lần đầu chạy: tạo .env để người dùng điền khóa Alpaca.
if not (ROOT / ".env").exists():
    shutil.copy(ROOT / ".env.example", ROOT / ".env")

import streamlit as st

from modules import ui

st.set_page_config(
    page_title="Phân tích dữ liệu tài chính quy mô lớn",
    page_icon="📊",
    layout="wide",
)

# Giữ nguyên cấu trúc 4 trang của chương trình.
page = st.navigation(
    [
        st.Page(
            "views/tong_quan.py",
            title="Tổng quan hệ thống",
            icon="🖥️",
            default=True,
        ),
        st.Page(
            "views/luong_gia.py",
            title="Luồng dữ liệu giá",
            icon="📈",
        ),
        st.Page(
            "views/cam_xuc.py",
            title="Cảm xúc tin tức",
            icon="📰",
        ),
        st.Page(
            "views/doi_chieu.py",
            title="Đối chiếu tin tức và giá",
            icon="🔗",
        ),
    ]
)

# Điều khiển chế độ xem và làm mới dùng chung cho 4 trang.
with st.sidebar:
    mode = st.radio(
        "Chế độ xem",
        ["Live", "Historical"],
        horizontal=True,
        key="view_mode",
    )

    if mode == "Live":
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
        min_d, max_d = ui.available_date_bounds()
        st.session_state.setdefault("hist_start", max_d)
        st.session_state.setdefault("hist_end", max_d)

        start_date = st.date_input(
            "Từ ngày (giờ VN)",
            key="hist_start",
        )
        end_date = st.date_input(
            "Đến ngày (giờ VN)",
            key="hist_end",
        )

        if start_date is None or end_date is None:
            st.error("Vui lòng chọn đầy đủ ngày bắt đầu và ngày kết thúc.")
        elif start_date > end_date:
            st.error("Ngày bắt đầu không được lớn hơn ngày kết thúc.")
        else:
            st.caption(
                f"Đang xem dữ liệu đã lưu: **{ui.range_label()}** (giờ VN). "
                "Chế độ Historical không tự làm mới."
            )
            st.caption(
                "Lưu ý: tin tức mặc định lọc theo `published_at` (ngày xuất bản). "
                "Cột `collected_at` chỉ có ở các tin thu thập sau khi cập nhật "
                "(tin cũ giữ NULL, không suy diễn lại)."
            )

    with st.expander("Thông tin nâng cao"):
        st.caption(
            "Dashboard chính chỉ hiển thị dữ liệu giao dịch trực tiếp "
            "được cung cấp qua Alpaca (IEX feed)."
        )
        st.caption(
            "Replay là công cụ diễn tập, kiểm thử Redpanda và Flink; "
            "không phải nguồn giá giao dịch trực tiếp của Dashboard."
        )
        st.caption(
            "Dữ liệu Replay và dữ liệu cũ không được trộn vào kết quả phân tích "
            "(cả ở chế độ Live lẫn Historical)."
        )

st.title(page.title)

if ui.is_historical() and ui.selected_date_range() is None:
    st.error(
        "Khoảng ngày Historical không hợp lệ. "
        "Vui lòng chọn ngày bắt đầu nhỏ hơn hoặc bằng ngày kết thúc ở thanh bên."
    )
    st.stop()

# Chỉ cho phép vào các trang phân tích khi đã có mã cổ phiếu.
if page.title != "Tổng quan hệ thống" and not ui.symbols():
    st.info(
        "Chưa có mã cổ phiếu. "
        "Vào trang Tổng quan hệ thống, nhập mã và bấm Lưu cài đặt."
    )
    st.stop()

page.run()