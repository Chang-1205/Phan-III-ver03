import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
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
    kind = st.radio("Kiểu giá", ["Giá (USD)", "% thay đổi", "Nến OHLC (1 mã)"], horizontal=True)
else:
    left, right = st.columns(2)
    minutes = left.selectbox(
        "Khoảng thời gian",
        [30, 120, 1440, 0],
        index=2,
        format_func={30: "30 phút cuối", 120: "2 giờ cuối", 1440: "24 giờ cuối", 0: "Tất cả"}.get,
    )
    kind = right.radio("Kiểu giá", ["Giá (USD)", "% thay đổi", "Nến OHLC (1 mã)"], horizontal=True)


def _period_ohlc_summary(df: pd.DataFrame) -> pd.DataFrame:
    """Tổng hợp OHLC, khối lượng, số giao dịch và % thay đổi theo mã trong tập dữ liệu đang lọc."""
    rows = []
    for sym, g in df.groupby("symbol", sort=True):
        g = g.sort_values("timestamp")
        open_val = g["open"].dropna().iloc[0] if "open" in g and g["open"].notna().any() else g["price"].iloc[0]
        high_val = g["high"].max() if "high" in g and g["high"].notna().any() else g["price"].max()
        low_val = g["low"].min() if "low" in g and g["low"].notna().any() else g["price"].min()
        close_val = g["price"].iloc[-1]
        first_price = g["price"].iloc[0]
        pct = ((close_val / first_price) - 1) * 100 if len(g) > 1 and first_price else float("nan")
        rows.append(
            {
                "Mã": sym,
                "Cửa sổ 1 phút": len(g),
                "Mở đầu kỳ": open_val,
                "Cao nhất kỳ": high_val,
                "Thấp nhất kỳ": low_val,
                "Đóng cuối kỳ": close_val,
                "% thay đổi": pct,
                "Tổng khối lượng": int(g["volume"].fillna(0).sum()) if "volume" in g else None,
                "Tổng giao dịch": int(g["trade_count"].fillna(0).sum()) if "trade_count" in g else None,
            }
        )
    return pd.DataFrame(rows)


def render():
    df = ui.load_prices()
    if not df.empty and "close" in df:
        df = df.assign(price=df["close"].fillna(df["price"]))

    cells = [c for _ in range(0, len(all_symbols), 5) for c in st.columns(5)]
    for col, sym in zip(cells, all_symbols):
        s = df[df["symbol"] == sym]
        if s.empty:
            col.metric(sym, "Chưa có")
            continue
        ref = s["price"].iloc[0] if historical else s["price"].iloc[-2] if len(s) > 1 else None
        change = (
            f"{(s['price'].iloc[-1] / ref - 1) * 100:+.2f}%"
            if len(s) > 1 and ref and pd.notna(ref)
            else None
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
    df["pct"] = df.groupby("symbol")["price"].transform(lambda s: (s / s.iloc[0] - 1) * 100)

    if historical:
        m1, m2, m3 = st.columns(3)
        m1.metric("Số cửa sổ 1 phút", f"{len(df):,}")
        m2.metric("Tổng khối lượng", f"{int(df['volume'].fillna(0).sum()):,}" if "volume" in df else "-")
        m3.metric(
            "Tổng số giao dịch",
            f"{int(df['trade_count'].fillna(0).sum()):,}" if "trade_count" in df else "-",
        )

    if kind == "Nến OHLC (1 mã)":
        available = sorted(df["symbol"].unique())
        candle_sym = st.selectbox("Chọn mã xem nến OHLC", available, key="candle_symbol")
        cs = df[df["symbol"] == candle_sym].sort_values("time")
        has_ohlc = {"open", "high", "low"}.issubset(cs.columns) and cs[["open", "high", "low"]].notna().all(axis=1).any()
        if not has_ohlc:
            st.warning(f"Dữ liệu của {candle_sym} chưa có đủ cột OHLC để vẽ biểu đồ nến.")
        else:
            fig = go.Figure(
                data=[
                    go.Candlestick(
                        x=cs["time"],
                        open=cs["open"],
                        high=cs["high"],
                        low=cs["low"],
                        close=cs["price"],
                        name=candle_sym,
                    )
                ]
            )
            fig.update_layout(
                xaxis_rangeslider_visible=False,
                xaxis_title="Thời gian (giờ VN)",
                yaxis_title="Giá (USD)",
                height=440,
                margin=dict(t=20, b=20),
            )
            st.plotly_chart(fig, width="stretch")
    else:
        y = "price" if kind == "Giá (USD)" else "pct"
        fig = px.line(df, x="time", y=y, color="symbol", markers=True, labels={"time": "Thời gian", y: kind, "symbol": "Mã"})
        st.plotly_chart(fig, width="stretch")

    st.subheader("Thống kê OHLC tổng hợp theo mã" + (" (trong kỳ)" if historical else ""))
    summary = _period_ohlc_summary(df)
    st.dataframe(
        summary,
        hide_index=True,
        width="stretch",
        column_config={
            "Mở đầu kỳ": st.column_config.NumberColumn(format="$%.2f"),
            "Cao nhất kỳ": st.column_config.NumberColumn(format="$%.2f"),
            "Thấp nhất kỳ": st.column_config.NumberColumn(format="$%.2f"),
            "Đóng cuối kỳ": st.column_config.NumberColumn(format="$%.2f"),
            "% thay đổi": st.column_config.NumberColumn(format="%+.2f%%"),
        },
    )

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
    slug = ui.range_slug()
    file_name = f"gia_1_phut_{slug}.csv" if slug else "gia_1_phut.csv"
    st.download_button(
        "Tải dữ liệu (CSV)",
        full_table.to_csv(index=False).encode("utf-8-sig"),
        file_name,
        "text/csv",
    )


ui.live(render)
