import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

from modules import ui
from modules.sentiment import config as ncfg, price_link as pl

all_symbols = ui.symbols()
st.caption("Mô hình FinBERT (tin tiếng Anh). Điểm cảm xúc = P(tích cực) − P(tiêu cực), từ −1 đến +1. Giờ Việt Nam.")
a, b = st.columns(2)
hours = a.selectbox("Khoảng tin", [6, 24, 72, 0], index=1, format_func=lambda h: f"{h} giờ qua" if h else "Tất cả")
labels = b.multiselect("Loại cảm xúc trong danh sách", list(ui.LABELS), default=list(ui.LABELS), format_func=ui.LABELS.get)


def chart(sym, prices, news):
    """Cùng một cấu trúc và chú giải cho mọi mã, kể cả khi thiếu dữ liệu."""
    p, n = prices[prices["symbol"] == sym], news[news["symbol"] == sym]
    fig = make_subplots(rows=2, cols=1, shared_xaxes=True, vertical_spacing=0.12,
                        subplot_titles=("Giá đóng cửa sổ 1 phút (USD)", "Điểm cảm xúc từng tin"))
    x = ui.vn_time(p["timestamp"]) if len(p) else []
    fig.add_trace(go.Scatter(x=x, y=p["price"], name="Giá", mode="lines+markers", line_color="#2563eb"), 1, 1)
    for key, name in ui.LABELS.items():
        m = n[n["label"] == key]
        fig.add_trace(go.Scatter(x=ui.vn_time(m["published_at"]) if len(m) else [None],
                                 y=m["score"] if len(m) else [None], name=name, mode="markers", text=m["headline"],
                                 marker=dict(size=11, symbol="diamond", color=ui.COLORS[key])), 2, 1)
    for row, empty, text in ((1, p.empty, "Chưa có dữ liệu giá"), (2, n.empty, "Chưa có dữ liệu cảm xúc")):
        if empty:
            axis = "" if row == 1 else "2"
            fig.add_annotation(text=text, x=0.5, y=0.5, xref=f"x{axis} domain", yref=f"y{axis} domain", showarrow=False)
    fig.update_yaxes(range=[-1.1, 1.1], row=2, col=1)
    fig.update_layout(height=520, showlegend=True, legend_orientation="h", margin=dict(t=40, b=10))
    return fig


def render():
    news, unrelated = ui.load_news()
    prices = ui.load_prices()
    if hours and len(news):
        news = news[news["published_at"] >= pd.Timestamp.now(tz="UTC") - pd.Timedelta(hours=hours)]
    if news.empty:
        news = pd.DataFrame(columns=["symbol", "published_at", "label", "score", "headline", "source", "url"])
    worker = ncfg.read_status(ncfg.FINBERT_STATUS)
    cols = st.columns(5)
    cols[0].metric("Tin liên quan", len(news))
    for col, (key, name) in zip(cols[1:4], ui.LABELS.items()):
        col.metric(name, int((news["label"] == key).sum()))
    cols[4].metric("Điểm trung bình", f"{news['score'].mean():+.2f}" if len(news) else "Chưa có")
    st.caption(f"Không tính vào thống kê: {len(unrelated)} bản ghi chỉ được gắn mã (không nhắc đến công ty); "
               f"{worker.get('skipped_language', 0)} tin không phải tiếng Anh và {worker.get('dead_lettered', 0)} tin lỗi "
               "chưa phân tích được (lần chạy gần nhất).")

    stats = pd.DataFrame([{"Mã": s, "Số tin": int((news["symbol"] == s).sum()),
                           **{name: int(((news["symbol"] == s) & (news["label"] == k)).sum()) for k, name in ui.LABELS.items()},
                           "Điểm TB": news.loc[news["symbol"] == s, "score"].mean()} for s in all_symbols])
    st.dataframe(stats, hide_index=True, width="stretch")

    st.subheader("Giá và cảm xúc theo thời gian")
    if len(news) and len(prices):
        prices = prices[prices["timestamp"] >= news["published_at"].min() - pd.Timedelta(hours=1)]
    sym = st.selectbox("Mã xem biểu đồ", all_symbols, key="chart_symbol")
    st.plotly_chart(chart(sym, prices, news), width="stretch", key=f"chart_{sym}")

    st.subheader("Danh sách tin")
    columns = {"published_at": "Công bố", "symbol": "Mã", "headline": "Tiêu đề", "label": "Cảm xúc",
               "score": "Điểm", "source": "Nguồn", "url": "Liên kết"}
    for title, data in (("Tin liên quan", news[news["label"].isin(labels)]),
                        ("Tin chỉ được gắn mã (không tính)", unrelated)):
        if data.empty:
            st.caption(f"{title}: chưa có.")
            continue
        t = data.sort_values("published_at", ascending=False).head(100)
        t = t.assign(published_at=ui.vn_time(t["published_at"]), label=t["label"].map(ui.LABELS))
        with st.expander(f"{title} ({len(data)})", expanded=title == "Tin liên quan"):
            st.dataframe(t[list(columns)].rename(columns=columns), hide_index=True, width="stretch",
                         column_config={"Liên kết": st.column_config.LinkColumn(display_text="Mở bài"),
                                        "Điểm": st.column_config.NumberColumn(format="%+.2f")})


ui.live(render)
