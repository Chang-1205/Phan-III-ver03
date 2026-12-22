import pandas as pd
import plotly.express as px
import streamlit as st

from modules import ui

st.caption("Alpaca → Producer → Redpanda → Flink (cửa sổ 1 phút) → Consumer → SQLite. Giờ hiển thị: Việt Nam.")
all_symbols = ui.symbols()
picked = st.multiselect("Mã cổ phiếu", all_symbols, default=all_symbols)
left, right = st.columns(2)
minutes = left.selectbox("Khoảng thời gian", [30, 120, 1440, 0], index=2,
                         format_func={30: "30 phút cuối", 120: "2 giờ cuối", 1440: "24 giờ cuối", 0: "Tất cả"}.get)
kind = right.radio("Kiểu giá", ["Giá (USD)", "% thay đổi"], horizontal=True)


def render():
    df = ui.load_prices()
    cells = [c for _ in range(0, len(all_symbols), 5) for c in st.columns(5)]
    for col, sym in zip(cells, all_symbols):
        s = df[df["symbol"] == sym]
        if s.empty:
            col.metric(sym, "Chưa có")
            continue
        change = f"{(s['price'].iloc[-1] / s['price'].iloc[-2] - 1) * 100:+.2f}%" if len(s) > 1 else None
        col.metric(sym, f"${s['price'].iloc[-1]:,.2f}", change)
        col.caption(f"Cập nhật {ui.vn_text(s['timestamp'].iloc[-1].timestamp() * 1000)}")
    df = df[df["symbol"].isin(picked)]
    if minutes and len(df):
        df = df[df["timestamp"] >= df["timestamp"].max() - pd.Timedelta(minutes=minutes)]
    if df.empty:
        st.info("Chưa có cửa sổ giá cho lựa chọn này. Kiểm tra trang Tổng quan và giờ giao dịch Mỹ.")
        return
    df = df.assign(time=ui.vn_time(df["timestamp"]))
    df["pct"] = df.groupby("symbol")["price"].transform(lambda s: (s / s.iloc[0] - 1) * 100)
    y = "price" if kind == "Giá (USD)" else "pct"
    fig = px.line(df, x="time", y=y, color="symbol", markers=True, labels={"time": "Thời gian", y: kind, "symbol": "Mã"})
    st.plotly_chart(fig, width="stretch")
    st.subheader("Kết quả cửa sổ 1 phút từ Flink")
    names = {"symbol": "Mã", "time": "Kết thúc cửa sổ", "open": "Mở", "high": "Cao", "low": "Thấp",
             "price": "Đóng", "volume": "Khối lượng", "trade_count": "Số giao dịch"}
    if "close" in df:
        df["price"] = df["close"].fillna(df["price"])
    table = df.sort_values("time", ascending=False).head(100)[[c for c in names if c in df]].rename(columns=names)
    st.dataframe(table, hide_index=True, width="stretch")
    st.download_button("Tải dữ liệu (CSV)", table.to_csv(index=False).encode("utf-8-sig"), "gia_1_phut.csv", "text/csv")


ui.live(render)
