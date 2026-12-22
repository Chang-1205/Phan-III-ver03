import pandas as pd
import plotly.express as px
import streamlit as st

from modules import ui

historical = ui.is_historical()
st.caption("Alpaca → Producer → Redpanda → Flink (cửa sổ 1 phút) → Consumer → SQLite. Giờ hiển thị: Việt Nam.")
if historical:
    st.info(f"Chế độ Historical: dữ liệu giá Live trong khoảng {ui.range_label()} (giờ VN, không gồm Replay).")

all_symbols = ui.symbols()
picked = st.multiselect("Mã cổ phiếu", all_symbols, default=all_symbols)

if historical:
    minutes = 0
    kind = st.radio("Kiểu giá", ["Giá (USD)", "% thay đổi"], horizontal=True)
else:
    left, right = st.columns(2)
    minutes = left.selectbox(
        "Khoảng thời gian",
        [30, 120, 1440, 0],
        index=2,
        format_func={30: "30 phút cuối", 120: "2 giờ cuối", 1440: "24 giờ cuối", 0: "Tất cả"}.get,
    )
    kind = right.radio("Kiểu giá", ["Giá (USD)", "% thay đổi"], horizontal=True)


def render():
    df = ui.load_prices()
    cells = [c for _ in range(0, len(all_symbols), 5) for c in st.columns(5)]
    for col, sym in zip(cells, all_symbols):
        s = df[df["symbol"] == sym]
        if s.empty:
            col.metric(sym, "Chưa có")
            continue
        change = f"{(s['price'].iloc[-1] / s['price'].iloc[0] - 1) * 100:+.2f}%" if historical and len(s) > 1 else (
            f"{(s['price'].iloc[-1] / s['price'].iloc[-2] - 1) * 100:+.2f}%" if len(s) > 1 else None
        )
        col.metric(sym, f"${s['price'].iloc[-1]:,.2f}", change)
        prefix = "Cuối kỳ" if historical else "Cập nhật"
        col.caption(f"{prefix} {ui.vn_text(s['timestamp'].iloc[-1].timestamp() * 1000)}")

    df = df[df["symbol"].isin(picked)]
    if minutes and len(df):
        df = df[df["timestamp"] >= df["timestamp"].max() - pd.Timedelta(minutes=minutes)]
    if df.empty:
        msg = (
            f"Chưa có cửa sổ giá Live cho khoảng {ui.range_label()} (giờ VN)."
            if historical
            else "Chưa có cửa sổ giá cho lựa chọn này. Kiểm tra trang Tổng quan và giờ giao dịch Mỹ."
        )
        st.info(msg)
        return

    df = df.assign(time=ui.vn_time(df["timestamp"]))
    if "close" in df:
        df["price"] = df["close"].fillna(df["price"])
    df["pct"] = df.groupby("symbol")["price"].transform(lambda s: (s / s.iloc[0] - 1) * 100)

    if historical:
        m1, m2, m3 = st.columns(3)
        m1.metric("Số cửa sổ 1 phút", f"{len(df):,}")
        m2.metric("Tổng khối lượng", f"{int(df['volume'].fillna(0).sum()):,}" if "volume" in df else "-")
        m3.metric(
            "Tổng số giao dịch",
            f"{int(df['trade_count'].fillna(0).sum()):,}" if "trade_count" in df else "-",
        )

    y = "price" if kind == "Giá (USD)" else "pct"
    fig = px.line(df, x="time", y=y, color="symbol", markers=True, labels={"time": "Thời gian", y: kind, "symbol": "Mã"})
    st.plotly_chart(fig, width="stretch")

    st.subheader("Kết quả cửa sổ 1 phút từ Flink")
    names = {
        "symbol": "Mã",
        "time": "Kết thúc cửa sổ",
        "open": "Mở",
        "high": "Cao",
        "low": "Thấp",
        "price": "Đóng",
        "volume": "Khối lượng",
        "trade_count": "Số giao dịch",
    }
    full_table = df.sort_values("time", ascending=False)[[c for c in names if c in df]].rename(columns=names)
    st.dataframe(full_table.head(100), hide_index=True, width="stretch")
    if len(full_table) > 100:
        st.caption(f"Bảng hiển thị 100 cửa sổ mới nhất / tổng số {len(full_table):,} cửa sổ. File CSV tải về chứa đầy đủ.")
    st.download_button(
        "Tải dữ liệu (CSV)",
        full_table.to_csv(index=False).encode("utf-8-sig"),
        "gia_1_phut.csv",
        "text/csv",
    )


ui.live(render)
