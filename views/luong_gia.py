import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

from modules import theme, ui

historical = ui.is_historical()

theme.page_header(
    "Dữ liệu giá cổ phiếu",
    "Luồng thu thập gần thời gian thực: Alpaca (IEX) → Redpanda → Apache Flink (cửa sổ 1 phút) → SQLite.",
    part="IIIA",
    historical=historical,
    range_text=ui.range_label(),
)

all_symbols = ui.symbols()

DISPLAY_MODES = [
    "Gộp trên 1 biểu đồ",
    "Tách từng mã",
    "Xem 1 mã",
]

if historical:
    c1, c2 = st.columns([1.45, 1.0])
    picked = c1.multiselect("Mã cổ phiếu hiển thị", all_symbols, default=all_symbols)
    kind = c2.radio(
        "Kiểu biểu đồ",
        ["% thay đổi", "Giá (USD)", "Nến OHLC"],
        horizontal=True,
    )
    minutes = 0
else:
    c1, c2, c3 = st.columns([1.4, 0.9, 1.15])
    picked = c1.multiselect("Mã cổ phiếu hiển thị", all_symbols, default=all_symbols)
    minutes = c2.selectbox(
        "Khung thời gian gần nhất",
        [0, 30, 120, 360, 1440],
        index=0,
        format_func={
            0: "Toàn bộ đã lưu",
            30: "30 phút cuối",
            120: "2 giờ cuối",
            360: "6 giờ cuối (1 phiên)",
            1440: "24 giờ cuối",
        }.get,
        help="Mặc định hiển thị toàn bộ dữ liệu trực tiếp đã lưu để không bị ẩn mã lệch giờ giao dịch (ví dụ phiên Mỹ 04:00 vs trước phiên 20:50). Để lọc theo ngày hoặc giờ cụ thể, chuyển sang chế độ Lịch sử ở thanh bên.",
    )
    kind = c3.radio(
        "Kiểu biểu đồ",
        ["Giá (USD)", "% thay đổi", "Nến OHLC"],
        horizontal=True,
    )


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
        range_pct = ((high_val - low_val) / open_val) * 100 if open_val else float("nan")
        rows.append(
            {
                "Mã": sym,
                "Cửa sổ 1 phút": len(g),
                "Mở đầu kỳ": open_val,
                "Cao nhất": high_val,
                "Thấp nhất": low_val,
                "Đóng cuối kỳ": close_val,
                "% thay đổi": pct,
                "Biên độ (%)": range_pct,
                "Khối lượng": int(g["volume"].fillna(0).sum()) if "volume" in g else 0,
                "Số giao dịch": int(g["trade_count"].fillna(0).sum()) if "trade_count" in g else 0,
            }
        )
    return pd.DataFrame(rows)


def _price_summary_bullets(summary: pd.DataFrame, df: pd.DataFrame) -> list[str]:
    bullets: list[str] = []
    if summary.empty:
        return bullets
    span = (
        f"{ui.vn_short(df['timestamp'].min().timestamp() * 1000)} → "
        f"{ui.vn_short(df['timestamp'].max().timestamp() * 1000)}"
    )
    bullets.append(
        f"Phạm vi giao dịch thực tế trong kỳ: {span} (giờ VN), tổng cộng {len(df):,} cửa sổ 1 phút."
    )
    valid_pct = summary.dropna(subset=["% thay đổi"])
    if not valid_pct.empty:
        top = valid_pct.sort_values("% thay đổi", ascending=False).iloc[0]
        bot = valid_pct.sort_values("% thay đổi", ascending=True).iloc[0]
        if len(valid_pct) > 1:
            bullets.append(
                f"Hiệu suất giá: cao nhất {top['Mã']} ({top['% thay đổi']:+.2f}%), "
                f"thấp nhất {bot['Mã']} ({bot['% thay đổi']:+.2f}%)."
            )
        else:
            bullets.append(f"Hiệu suất giá của {top['Mã']}: {top['% thay đổi']:+.2f}%.")
    if "Khối lượng" in summary and summary["Khối lượng"].sum() > 0:
        top_vol = summary.sort_values("Khối lượng", ascending=False).iloc[0]
        bullets.append(
            f"Thanh khoản lớn nhất trên luồng IEX: {top_vol['Mã']} "
            f"({int(top_vol['Khối lượng']):,} cổ phiếu, {int(top_vol['Số giao dịch']):,} giao dịch)."
        )
    return bullets


def _has_ohlc(df: pd.DataFrame) -> bool:
    return (
        {"open", "high", "low"}.issubset(df.columns)
        and df[["open", "high", "low"]].notna().all(axis=1).any()
    )


def _line_combined_fig(df: pd.DataFrame, y: str, y_title: str, height: int = 410) -> go.Figure:
    fig = px.line(
        df,
        x="time",
        y=y,
        color="symbol",
        color_discrete_sequence=theme.SYMBOL_COLORS,
        labels={"time": "Thời gian (giờ VN)", y: y_title, "symbol": "Mã"},
    )
    fig.update_traces(line=dict(width=2.1), mode="lines+markers", marker=dict(size=4))
    if y == "pct":
        fig.add_hline(y=0, line_dash="dash", line_color="#94A3B8", line_width=1)
    return theme.style_plotly(
        fig,
        height=height,
        xaxis_title="Thời gian (giờ VN)",
        yaxis_title=y_title,
        hovermode="x unified",
    )


def _line_single_fig(
    cs: pd.DataFrame,
    sym: str,
    y: str,
    y_title: str,
    color: str,
    height: int = 290,
) -> go.Figure:
    fig = go.Figure(
        go.Scatter(
            x=cs["time"],
            y=cs[y],
            mode="lines+markers",
            name=sym,
            line=dict(color=color, width=2.1),
            marker=dict(size=4),
            hovertemplate=(
                f"<b>{sym}</b><br>%{{x|%H:%M %d/%m}}<br>"
                + ("Giá: $%{y:,.2f}" if y == "price" else "Thay đổi: %{y:+.2f}%")
                + "<extra></extra>"
            ),
        )
    )
    if y == "pct":
        fig.add_hline(y=0, line_dash="dash", line_color="#94A3B8", line_width=1)
    return theme.style_plotly(
        fig,
        height=height,
        xaxis_title="Thời gian (giờ VN)",
        yaxis_title=y_title,
        legend_top=False,
    )


def _ohlc_single_fig(cs: pd.DataFrame, sym: str, height: int = 440) -> go.Figure:
    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.07,
        row_heights=[0.74, 0.26],
    )
    fig.add_trace(
        go.Candlestick(
            x=cs["time"],
            open=cs["open"],
            high=cs["high"],
            low=cs["low"],
            close=cs["price"],
            increasing_line_color=theme.PALETTE["pos"],
            decreasing_line_color=theme.PALETTE["neg"],
            name=sym,
        ),
        row=1,
        col=1,
    )
    if "volume" in cs.columns:
        bar_colors = [
            theme.PALETTE["pos"] if c >= o else theme.PALETTE["neg"]
            for o, c in zip(cs["open"].fillna(cs["price"]), cs["price"])
        ]
        fig.add_trace(
            go.Bar(
                x=cs["time"],
                y=cs["volume"].fillna(0),
                name="Khối lượng",
                marker_color=bar_colors,
                opacity=0.68,
            ),
            row=2,
            col=1,
        )
    fig.update_layout(xaxis_rangeslider_visible=False)
    theme.style_plotly(fig, height=height, legend_top=True)
    fig.update_yaxes(title_text="Giá (USD)", row=1, col=1)
    fig.update_yaxes(title_text="Khối lượng", row=2, col=1)
    fig.update_xaxes(title_text="Thời gian (giờ VN)", row=2, col=1)
    return fig


def _ohlc_combined_fig(df: pd.DataFrame, symbols_list: list[str], height: int = 470) -> go.Figure:
    """Biểu đồ nến OHLC + khối lượng gộp nhiều mã trên cùng một khung (màu phân biệt từng mã; nến đặc = tăng, rỗng = giảm)."""
    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.07,
        row_heights=[0.72, 0.28],
    )
    has_vol = "volume" in df.columns
    for idx, sym in enumerate(symbols_list):
        cs = df[df["symbol"] == sym].sort_values("time")
        if cs.empty or not _has_ohlc(cs):
            continue
        color = theme.SYMBOL_COLORS[idx % len(theme.SYMBOL_COLORS)]
        fig.add_trace(
            go.Candlestick(
                x=cs["time"],
                open=cs["open"],
                high=cs["high"],
                low=cs["low"],
                close=cs["price"],
                name=sym,
                legendgroup=sym,
                increasing=dict(line=dict(color=color, width=1.4), fillcolor=color),
                decreasing=dict(line=dict(color=color, width=1.4), fillcolor="rgba(255,255,255,0.65)"),
            ),
            row=1,
            col=1,
        )
        if has_vol:
            fig.add_trace(
                go.Bar(
                    x=cs["time"],
                    y=cs["volume"].fillna(0),
                    name=f"KL {sym}",
                    legendgroup=sym,
                    showlegend=False,
                    marker_color=color,
                    opacity=0.65,
                ),
                row=2,
                col=1,
            )
    fig.update_layout(xaxis_rangeslider_visible=False, barmode="stack")
    theme.style_plotly(fig, height=height, legend_top=True)
    fig.update_yaxes(title_text="Giá (USD)", row=1, col=1)
    fig.update_yaxes(title_text="Khối lượng", row=2, col=1)
    fig.update_xaxes(title_text="Thời gian (giờ VN)", row=2, col=1)
    return fig


def _sym_mini_caption(row: pd.Series) -> str:
    pct_txt = f"{row['% thay đổi']:+.2f}%" if pd.notna(row["% thay đổi"]) else "—"
    return (
        f"**{row['Mã']}** · {int(row['Cửa sổ 1 phút'])} cửa sổ · "
        f"Mở ${row['Mở đầu kỳ']:,.2f} → Đóng ${row['Đóng cuối kỳ']:,.2f} ({pct_txt}) · "
        f"KL {int(row['Khối lượng']):,}"
    )


def render():
    df_all = ui.load_prices()
    if not df_all.empty and "close" in df_all:
        df_all = df_all.assign(price=df_all["close"].fillna(df_all["price"]))

    # Dãy thẻ giá từng mã kiểu bảng điện tử tài chính
    card_items = []
    for sym in all_symbols:
        s = df_all[df_all["symbol"] == sym] if not df_all.empty else df_all
        if s.empty:
            card_items.append(
                {
                    "symbol": sym,
                    "price": "Chưa có",
                    "badge": "Trống",
                    "badge_tone": "neu",
                    "meta": "Chờ giao dịch từ Alpaca IEX",
                }
            )
            continue
        ref = s["price"].iloc[0] if historical else (s["price"].iloc[-2] if len(s) > 1 else None)
        pct_val = (
            (s["price"].iloc[-1] / ref - 1) * 100
            if len(s) > 1 and ref and pd.notna(ref)
            else None
        )
        if pct_val is None:
            badge, badge_tone = "—", "neu"
        elif pct_val > 0:
            badge, badge_tone = f"{pct_val:+.2f}%", "pos"
        elif pct_val < 0:
            badge, badge_tone = f"{pct_val:+.2f}%", "neg"
        else:
            badge, badge_tone = "0.00%", "neu"
        prefix = "Cuối kỳ" if historical else "Cập nhật"
        card_items.append(
            {
                "symbol": sym,
                "price": f"${s['price'].iloc[-1]:,.2f}",
                "badge": badge,
                "badge_tone": badge_tone,
                "meta": f"{prefix}: {ui.vn_short(s['timestamp'].iloc[-1].timestamp() * 1000)}",
            }
        )
    theme.ticker_cards(card_items)

    df_picked = df_all[df_all["symbol"].isin(picked)] if not df_all.empty else df_all
    hidden_by_window: list[str] = []
    if minutes and len(df_picked):
        cutoff = df_picked["timestamp"].max() - pd.Timedelta(minutes=minutes)
        df = df_picked[df_picked["timestamp"] >= cutoff].copy()
        before_syms = set(df_picked["symbol"].unique())
        after_syms = set(df["symbol"].unique())
        hidden_by_window = sorted(before_syms - after_syms)
    else:
        df = df_picked.copy()

    if hidden_by_window:
        st.caption(
            f"Khung lọc hiện tại đang ẩn {', '.join(hidden_by_window)} vì giao dịch gần nhất nằm ngoài khoảng này. "
            "Chọn **24 giờ cuối** hoặc **Toàn bộ đã lưu** để xem đầy đủ các mã."
        )

    if df.empty:
        title = (
            "Chưa có dữ liệu giá trực tiếp trong khoảng đã chọn"
            if historical
            else "Chưa có cửa sổ giá cho lựa chọn hiện tại"
        )
        detail = (
            f"Khoảng lọc: {ui.range_label()}. Thử chọn khoảng ngày/giờ khác ở thanh bên."
            if historical
            else "Kiểm tra trạng thái dịch vụ ở Tổng quan hệ thống và khung giờ giao dịch sàn Mỹ (21:30–04:00 mùa đông, giờ VN)."
        )
        theme.empty_state(title, detail)
        return

    df = df.assign(time=ui.vn_time(df["timestamp"]))
    df["pct"] = df.groupby("symbol")["price"].transform(lambda s: (s / s.iloc[0] - 1) * 100)
    available = sorted(df["symbol"].unique())

    # Thanh chọn chế độ hiển thị: gộp chung / tách từng mã / xem chi tiết 1 mã
    d_col, s_col = st.columns([1.45, 1.0], gap="medium")
    display_mode = d_col.radio(
        "Cách hiển thị biểu đồ & OHLC",
        DISPLAY_MODES,
        horizontal=True,
        key="price_display_mode",
    )
    focus_sym = None
    if display_mode == "Xem 1 mã":
        focus_sym = s_col.selectbox(
            "Chọn mã cổ phiếu",
            available,
            key="price_focus_symbol",
        )
        view_df = df[df["symbol"] == focus_sym].copy()
        view_symbols = [focus_sym]
    else:
        view_df = df
        view_symbols = available
        if display_mode == "Gộp trên 1 biểu đồ" and kind == "Nến OHLC" and len(available) > 1:
            s_col.caption(
                "Nến đặc = tăng, nến rỗng = giảm (màu theo từng mã). Nếu chênh lệch thị giá lớn, chọn **Tách từng mã** để xem rõ biên độ từng nến."
            )

    summary = _period_ohlc_summary(view_df)
    summary_by_sym = summary.set_index("Mã", drop=False) if not summary.empty else pd.DataFrame()
    span_str = (
        f"{ui.vn_short(view_df['timestamp'].min().timestamp() * 1000)} → "
        f"{ui.vn_short(view_df['timestamp'].max().timestamp() * 1000)} (giờ VN)"
    )

    if historical:
        total_vol = int(view_df["volume"].fillna(0).sum()) if "volume" in view_df else 0
        total_tr = int(view_df["trade_count"].fillna(0).sum()) if "trade_count" in view_df else 0
        valid_pct = summary.dropna(subset=["% thay đổi"])
        leader_txt = "—"
        leader_tone = "hist"
        leader_sub = "Cần ít nhất 2 cửa sổ/mã"
        if not valid_pct.empty:
            lead = valid_pct.sort_values("% thay đổi", ascending=False).iloc[0]
            leader_txt = f"{lead['Mã']} ({lead['% thay đổi']:+.2f}%)"
            leader_tone = "pos" if lead["% thay đổi"] >= 0 else "neg"
            leader_sub = "Biến động mạnh nhất theo chiều tăng" if len(valid_pct) > 1 else "Biến động giá trong kỳ"

        theme.kpi_row(
            [
                {"label": "Tổng cửa sổ 1 phút", "value": f"{len(view_df):,}", "sub": f"{view_df['symbol'].nunique()} mã hiển thị", "tone": "hist"},
                {"label": "Tổng khối lượng (IEX)", "value": f"{total_vol:,}", "sub": "Cổ phiếu khớp qua IEX", "tone": "blue"},
                {"label": "Tổng số giao dịch", "value": f"{total_tr:,}", "sub": "Khử trùng theo mã giao dịch", "tone": "blue"},
                {"label": "Dẫn đầu trong kỳ" if len(view_symbols) > 1 else "Biến động giá", "value": leader_txt, "sub": leader_sub, "tone": leader_tone},
            ]
        )
        theme.summary_box("Nhận xét tổng quát kỳ dữ liệu giá", _price_summary_bullets(summary, view_df))

    # ------------------------------------------------------------------
    # Biểu đồ chính (hỗ trợ gộp 1 biểu đồ, tách từng mã, hoặc xem 1 mã)
    # ------------------------------------------------------------------
    scope_label = f" — {focus_sym}" if focus_sym else f" ({len(view_symbols)} mã)"
    theme.section_heading(
        f"Biểu đồ {kind.lower()}{scope_label}",
        f"Phạm vi dữ liệu thực: {span_str}",
    )

    if kind == "Nến OHLC":
        if display_mode == "Gộp trên 1 biểu đồ" and len(view_symbols) > 1:
            if not _has_ohlc(view_df):
                st.warning("Dữ liệu hiện tại chưa có đủ giá mở/cao/thấp để vẽ biểu đồ nến OHLC.")
            else:
                st.plotly_chart(
                    _ohlc_combined_fig(view_df, view_symbols),
                    width="stretch",
                    key="price_ohlc_combined",
                )
        elif display_mode == "Tách từng mã" and len(view_symbols) > 1:
            cols = st.columns(2, gap="medium")
            for idx, sym in enumerate(view_symbols):
                cs = view_df[view_df["symbol"] == sym].sort_values("time")
                with cols[idx % 2]:
                    if sym in summary_by_sym.index:
                        st.markdown(_sym_mini_caption(summary_by_sym.loc[sym]))
                    if not _has_ohlc(cs):
                        st.warning(f"{sym} chưa có đủ giá mở/cao/thấp.")
                    else:
                        st.plotly_chart(
                            _ohlc_single_fig(cs, sym, height=340),
                            width="stretch",
                            key=f"price_ohlc_split_{sym}",
                        )
        else:
            sym = view_symbols[0]
            cs = view_df[view_df["symbol"] == sym].sort_values("time")
            if not _has_ohlc(cs):
                st.warning(f"Dữ liệu của {sym} chưa có đủ giá mở/cao/thấp để vẽ biểu đồ nến OHLC.")
            else:
                st.plotly_chart(
                    _ohlc_single_fig(cs, sym, height=460),
                    width="stretch",
                    key=f"price_ohlc_single_{sym}",
                )
    else:
        y = "price" if kind == "Giá (USD)" else "pct"
        y_title = "Giá đóng cửa (USD)" if y == "price" else "Thay đổi so với đầu khung (%)"
        if display_mode == "Gộp trên 1 biểu đồ" and len(view_symbols) > 1:
            st.plotly_chart(
                _line_combined_fig(view_df, y, y_title),
                width="stretch",
                key=f"price_line_combined_{y}",
            )
        elif display_mode == "Tách từng mã" and len(view_symbols) > 1:
            cols = st.columns(2, gap="medium")
            for idx, sym in enumerate(view_symbols):
                cs = view_df[view_df["symbol"] == sym].sort_values("time")
                color = theme.SYMBOL_COLORS[idx % len(theme.SYMBOL_COLORS)]
                with cols[idx % 2]:
                    if sym in summary_by_sym.index:
                        st.markdown(_sym_mini_caption(summary_by_sym.loc[sym]))
                    st.plotly_chart(
                        _line_single_fig(cs, sym, y, y_title, color),
                        width="stretch",
                        key=f"price_line_split_{y}_{sym}",
                    )
        else:
            sym = view_symbols[0]
            cs = view_df[view_df["symbol"] == sym].sort_values("time")
            color = theme.SYMBOL_COLORS[available.index(sym) % len(theme.SYMBOL_COLORS)]
            st.plotly_chart(
                _line_single_fig(cs, sym, y, y_title, color, height=390),
                width="stretch",
                key=f"price_line_single_{y}_{sym}",
            )

    # ------------------------------------------------------------------
    # Chế độ Lịch sử: biểu đồ so sánh hiệu suất & khối lượng giữa các mã
    # ------------------------------------------------------------------
    if historical and len(summary) > 1:
        theme.section_heading("So sánh nhanh giữa các mã trong kỳ")
        left_c, right_c = st.columns(2, gap="medium")
        with left_c:
            valid = summary.dropna(subset=["% thay đổi"]).sort_values("% thay đổi", ascending=True)
            if not valid.empty:
                colors = [
                    theme.PALETTE["pos"] if v >= 0 else theme.PALETTE["neg"]
                    for v in valid["% thay đổi"]
                ]
                bar_ret = go.Figure(
                    go.Bar(
                        x=valid["% thay đổi"],
                        y=valid["Mã"],
                        orientation="h",
                        marker_color=colors,
                        text=[f"{v:+.2f}%" for v in valid["% thay đổi"]],
                        textposition="outside",
                    )
                )
                bar_ret.add_vline(x=0, line_color="#94A3B8", line_width=1)
                theme.style_plotly(
                    bar_ret,
                    height=280,
                    xaxis_title="Tỷ lệ thay đổi giá (%)",
                    yaxis_title="",
                    legend_top=False,
                )
                st.plotly_chart(bar_ret, width="stretch")
        with right_c:
            vol_df = summary.sort_values("Khối lượng", ascending=True)
            bar_vol = go.Figure(
                go.Bar(
                    x=vol_df["Khối lượng"],
                    y=vol_df["Mã"],
                    orientation="h",
                    marker_color=theme.PALETTE["iiia"],
                    text=[f"{int(v):,}" for v in vol_df["Khối lượng"]],
                    textposition="outside",
                )
            )
            theme.style_plotly(
                bar_vol,
                height=280,
                xaxis_title="Tổng khối lượng (IEX)",
                yaxis_title="",
                legend_top=False,
            )
            st.plotly_chart(bar_vol, width="stretch")

    # ------------------------------------------------------------------
    # Bảng tổng hợp OHLC và bảng chi tiết cửa sổ 1 phút
    # ------------------------------------------------------------------
    ohlc_title = f"Tổng hợp OHLC — {focus_sym}" if focus_sym else "Tổng hợp OHLC theo mã"
    theme.section_heading(ohlc_title + (" (trong kỳ)" if historical else ""))
    st.dataframe(
        summary,
        hide_index=True,
        width="stretch",
        column_config={
            "Mở đầu kỳ": st.column_config.NumberColumn(format="$%.2f"),
            "Cao nhất": st.column_config.NumberColumn(format="$%.2f"),
            "Thấp nhất": st.column_config.NumberColumn(format="$%.2f"),
            "Đóng cuối kỳ": st.column_config.NumberColumn(format="$%.2f"),
            "% thay đổi": st.column_config.NumberColumn(format="%+.2f%%"),
            "Biên độ (%)": st.column_config.NumberColumn(format="%.2f%%"),
        },
    )

    names = {
        "symbol": "Mã",
        "time": "Kết thúc cửa sổ (giờ VN)",
        "open": "Mở",
        "high": "Cao",
        "low": "Thấp",
        "price": "Đóng",
        "volume": "Khối lượng",
        "trade_count": "Số giao dịch",
    }
    full_table = view_df.sort_values("time", ascending=False)[[c for c in names if c in view_df]].rename(columns=names)

    with st.expander(f"Bảng dữ liệu cửa sổ 1 phút từ Apache Flink ({len(full_table):,} dòng)", expanded=not historical):
        st.dataframe(
            full_table.head(100),
            hide_index=True,
            width="stretch",
            column_config={
                "Mở": st.column_config.NumberColumn(format="$%.2f"),
                "Cao": st.column_config.NumberColumn(format="$%.2f"),
                "Thấp": st.column_config.NumberColumn(format="$%.2f"),
                "Đóng": st.column_config.NumberColumn(format="$%.2f"),
            },
        )
        if len(full_table) > 100:
            st.caption(f"Đang hiển thị 100 cửa sổ mới nhất / tổng số {len(full_table):,} cửa sổ. File CSV tải về chứa đầy đủ.")
        slug = ui.range_slug()
        sym_slug = f"_{focus_sym}" if focus_sym else ""
        file_name = f"gia_1_phut{sym_slug}_{slug}.csv" if slug else f"gia_1_phut{sym_slug}.csv"
        st.download_button(
            "Tải dữ liệu giá (CSV)",
            full_table.to_csv(index=False).encode("utf-8-sig"),
            file_name,
            "text/csv",
        )


ui.live(render)
