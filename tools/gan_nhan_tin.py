"""Trang gán nhãn tin thật để tạo tập nhãn tay (gold_labeled.csv) đánh giá FinBERT và từ điển.

Cố ý KHÔNG hiển thị điểm/nhãn của mô hình để người gán không bị ảnh hưởng. Nhãn lưu ngay vào data/news/gold_labels_<tên>.csv.
"""
from __future__ import annotations

import sys
from pathlib import Path

import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from modules.sentiment import config as cfg  # noqa: E402
from modules.sentiment import gold_labeling as gl  # noqa: E402

st.set_page_config(page_title="Gán nhãn tin", layout="wide")
st.title("Gán nhãn tin thật (tập vàng)")
with st.expander("Quy tắc gán nhãn: cảm xúc của văn bản, KHÔNG phải tác động lên giá", expanded=True):
    st.markdown(gl.RULES_MD)
st.caption("Hai người gán độc lập, sau đó gộp bằng `python -m modules.sentiment.gold_labeling merge ...` (xem docs/HUONG_DAN_GAN_NHAN.md).")

annotator = st.text_input("Tên người gán (viết liền, ví dụ trang, nam)", value=st.session_state.get("annotator", ""))
st.session_state["annotator"] = annotator

if not cfg.GOLD_TO_LABEL_CSV.exists():
    st.info("Chưa có mẫu cần gán nhãn. Tạo mẫu ngẫu nhiên từ tin THẬT (đã loại tin demo) trong cơ sở dữ liệu.")
    n = st.number_input("Số tin cần gán nhãn", min_value=20, max_value=1000, value=150, step=10)
    if st.button("Tạo mẫu"):
        from modules.sentiment.evaluate import export_sample
        try:
            st.success(f"Đã tạo {export_sample(int(n))} mục. Tải lại trang.")
        except SystemExit as exc:
            st.error(str(exc))
    st.stop()

if not gl.slug(annotator):
    st.warning("Nhập tên người gán để bắt đầu.")
    st.stop()

sample = gl.load_sample()
done = gl.load_labels(annotator)
keys = [(str(r.news_id), str(r.symbol)) for r in sample.itertuples()]
remaining = [i for i, k in enumerate(keys) if k not in done]
st.progress(len(done) / max(len(keys), 1), text=f"{len(done)}/{len(keys)} mục đã gán nhãn")

if not remaining:
    st.success("Đã gán nhãn xong toàn bộ mẫu. File: " + str(gl.labels_path(annotator)))
    st.stop()

idx = remaining[0]
row = sample.iloc[idx]
st.subheader(f"Mã: {row['symbol']}")
st.markdown(f"**{row['headline']}**")
if str(row["summary"]).strip():
    st.write(row["summary"])
label = st.radio("Cảm xúc của văn bản đối với công ty này (không dựa vào giá)", gl.ANNOTATION_LABELS, index=None, horizontal=True,
                 format_func={"positive": "Tích cực", "negative": "Tiêu cực", "neutral": "Trung tính",
                              "skip": "Không đánh giá được / không liên quan"}.get,
                 key=f"label_{idx}")
if st.button("Lưu và sang tin tiếp", disabled=label is None):
    gl.save_label(annotator, sample, str(row["news_id"]), str(row["symbol"]), label)
    st.rerun()
