"""Điểm khởi chạy duy nhất: streamlit run app.py"""
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
if not (ROOT / ".env").exists():          # lần đầu: tạo sẵn .env để chỉ việc điền khóa Alpaca
    shutil.copy(ROOT / ".env.example", ROOT / ".env")

import streamlit as st

from modules import ui

st.set_page_config(page_title="Phân tích dữ liệu tài chính quy mô lớn", page_icon="📊", layout="wide")
page = st.navigation([
    st.Page("views/tong_quan.py", title="Tổng quan hệ thống", icon="🖥️", default=True),
    st.Page("views/luong_gia.py", title="Luồng dữ liệu giá", icon="📈"),
    st.Page("views/cam_xuc.py", title="Cảm xúc tin tức", icon="📰"),
    st.Page("views/doi_chieu.py", title="Đối chiếu tin tức và giá", icon="🔗"),
])
with st.sidebar:
    st.toggle("Tự động làm mới", value=True, key="auto")
    st.select_slider("Chu kỳ làm mới (giây)", [5, 10, 15, 30, 60], value=10, key="every")
    with st.expander("Nâng cao"):
        st.selectbox("Nguồn dữ liệu giá", ["live", "replay", "legacy"], key="source",
                     format_func={"live": "Trực tiếp", "replay": "Phát lại (kiểm thử)", "legacy": "Dữ liệu cũ"}.get)
st.title(page.title)
if page.title != "Tổng quan hệ thống" and not ui.symbols():
    st.info("Chưa có mã cổ phiếu. Vào trang Tổng quan hệ thống, nhập mã và bấm Lưu cài đặt.")
    st.stop()
page.run()
