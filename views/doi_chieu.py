import pandas as pd
import plotly.express as px
import streamlit as st

from modules import ui
from modules.sentiment import config as ncfg, price_link as pl

selected = ui.symbols()
ALL = f"Tất cả {len(selected)} mã"
st.caption("So điểm cảm xúc của tin với lợi suất của mã đó sau 1, 3, 5 phút. " +
           ("Đã trừ lợi suất trung bình của các mã còn lại." if len(selected) > 1
            else "Chỉ có 1 mã nên dùng lợi suất thô (chưa loại biến động chung của thị trường)."))
choice = st.selectbox("Mã cổ phiếu", [ALL, *selected])


def render():
    news, _ = ui.load_news()
    prices = ui.load_prices()
    ev = pl.event_study(news, prices)       # tính trên mọi mã đã lưu (làm nhóm so sánh), lọc mã sau
    if choice != ALL:
        ev = ev[ev["symbol"] == choice]
    a, b = st.columns(2)
    a.metric("Tin liên quan", len(news[news["symbol"] == choice]) if choice != ALL and len(news) else len(news))
    b.metric("Tin ghép được với giá", ev["news_id"].nunique())
    if ev.empty:
        st.info("Chưa đủ dữ liệu để đối chiếu: tin cần công bố trong phiên giao dịch, khi hệ thống đang thu giá.")
        return
    summary = pl.summarize_event_study(ev)
    means = ev.groupby("k")["excess"].mean()
    table = pd.DataFrame({
        "Sau tin (phút)": summary["k"] * ncfg.WINDOW_SECONDS // 60,
        "Số mẫu hợp lệ": summary["n_clusters"],
        "Tương quan Spearman": summary["spearman_cluster"].round(3),
        "Lợi suất sau tin TB (%)": summary["k"].map(means).round(4),
        "Giá trị p": summary["p_bonf"].round(3),
        "Đủ điều kiện mẫu": summary["enough_n"].map({True: "Đủ", False: "Chưa đủ"}),
    })
    st.dataframe(table, hide_index=True, width="stretch")
    if not summary["enough_n"].all():
        st.warning(f"Mẫu chưa đủ (cần ≥ {ncfg.MIN_N_FOR_INFERENCE} mẫu và ≥ {ncfg.MIN_SESSIONS_FOR_INFERENCE} phiên). "
                   "Các dòng “Chưa đủ” chỉ mang tính mô tả.")
    st.caption("Mẫu = cặp (mã, phút công bố). Giá trị p: kiểm định hoán vị, hiệu chỉnh Bonferroni. "
               "Kết quả không chứng minh quan hệ nhân quả hay khả năng dự báo.")
    k = st.radio("Biểu đồ phân tán sau", sorted(ev["k"].unique()), horizontal=True,
                 format_func=lambda v: f"{v * ncfg.WINDOW_SECONDS // 60} phút")
    g = ev[ev["k"] == k]
    fig = px.scatter(g, x="score", y="excess", color="symbol",
                     labels={"score": "Điểm cảm xúc", "excess": "Lợi suất sau tin (%)", "symbol": "Mã"})
    st.plotly_chart(fig, width="stretch")


ui.live(render)
