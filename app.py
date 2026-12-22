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

# Điều khiển làm mới chung.
with st.sidebar:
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
            "Dữ liệu cũ không được trộn vào kết quả phân tích Live."
        )

st.title(page.title)

# Chỉ cho phép vào các trang phân tích khi đã có mã cổ phiếu.
if page.title != "Tổng quan hệ thống" and not ui.symbols():
    st.info(
        "Chưa có mã cổ phiếu. "
        "Vào trang Tổng quan hệ thống, nhập mã và bấm Lưu cài đặt."
    )
    st.stop()

page.run()