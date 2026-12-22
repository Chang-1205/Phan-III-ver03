import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

from modules import theme, ui
from modules.sentiment import config as ncfg, price_link as pl

selected = ui.symbols()
ALL = f"Tất cả {len(selected)} mã"
historical = ui.is_historical()

theme.page_header(
    "Tích hợp tin tức & giá cổ phiếu",
    "Đối chiếu cảm xúc tin tức với biến động giá và phản ứng ngắn hạn quanh thời điểm ra tin.",
    part="MERGE",
    historical=historical,
    range_text=ui.range_label(),
)


def _context_label(score, ret) -> str:
    if pd.isna(score) or pd.isna(ret):
        return "Chưa đủ dữ liệu"
    if score > 0.05 and ret > 0:
        return "Cùng chiều tăng"
    if score < -0.05 and ret < 0:
        return "Cùng chiều giảm"
    if abs(score) <= 0.05:
        return "Trung tính"
    return "Trái chiều"


def _span_text(series: pd.Series) -> str:
    if series.empty:
        return "chưa có"
    return (
        f"{ui.vn_short(series.min().timestamp() * 1000)} → "
        f"{ui.vn_short(series.max().timestamp() * 1000)}"
    )


def _combined_timeline_chart(sym: str, prices: pd.DataFrame, news: pd.DataFrame) -> go.Figure:
    """Biểu đồ hai tầng gọn trên cùng trục thời gian: giá 1 phút và điểm cảm xúc từng tin."""
    p = prices[prices["symbol"] == sym].sort_values("timestamp") if len(prices) else prices
    n = news[news["symbol"] == sym].sort_values("published_at") if len(news) else news

    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.12,
        row_heights=[0.56, 0.44],
        subplot_titles=(
            f"Giá đóng 1 phút — {sym} (USD)",
            f"Điểm cảm xúc FinBERT — {sym}",
        ),
    )

    if len(p):
        price_col = "close" if "close" in p and p["close"].notna().any() else "price"
        fig.add_trace(
            go.Scatter(
                x=ui.vn_time(p["timestamp"]),
                y=p[price_col].fillna(p["price"]),
                name="Giá (USD)",
                mode="lines+markers",
                line=dict(color=theme.PALETTE["iiia"], width=2),
                marker=dict(size=3.5),
            ),
            row=1,
            col=1,
        )

    for key, name in ui.LABELS.items():
        m = n[n["label"] == key] if len(n) else n
        if len(m):
            fig.add_trace(
                go.Scatter(
                    x=ui.vn_time(m["published_at"]),
                    y=m["score"],
                    name=name,
                    mode="markers",
                    text=m["headline"].fillna(""),
                    hovertemplate="%{text}<br>%{x|%H:%M %d/%m} · Điểm: %{y:+.3f}<extra></extra>",
                    marker=dict(
                        size=9,
                        symbol="diamond",
                        color=ui.COLORS[key],
                        line=dict(width=1, color="#FFFFFF"),
                    ),
                ),
                row=2,
                col=1,
            )

    fig.add_hline(y=0, line_dash="dash", line_color="#94A3B8", line_width=1, row=2, col=1)
    fig.update_yaxes(range=[-1.08, 1.08], row=2, col=1)

    for row, empty, msg in (
        (1, p.empty, "Chưa có dữ liệu giá trong khoảng này"),
        (2, n.empty, "Chưa có tin tức liên quan trong khoảng này"),
    ):
        if empty:
            axis = "" if row == 1 else "2"
            fig.add_annotation(
                text=msg,
                x=0.5,
                y=0.5,
                xref=f"x{axis} domain",
                yref=f"y{axis} domain",
                showarrow=False,
                font=dict(color="#64748B", size=12),
            )

    theme.style_plotly(fig, height=380, legend_top=True)
    fig.update_layout(margin=dict(l=14, r=14, t=54, b=16))
    fig.update_xaxes(title_text="Thời gian (giờ VN)", row=2, col=1)
    return fig


def _quadrant_chart(summary_df: pd.DataFrame) -> go.Figure:
    """Ma trận góc phần tư gọn: cảm xúc TB (X) × biến động giá % (Y)."""
    valid = summary_df.dropna(subset=["diem_tb", "doi_gia_%"]).copy()
    fig = go.Figure()
    if not valid.empty:
        valid["size_val"] = valid["so_tin"].clip(lower=1) * 5 + 14
        valid["context"] = [
            _context_label(s, r) for s, r in zip(valid["diem_tb"], valid["doi_gia_%"])
        ]
        color_map = {
            "Cùng chiều tăng": theme.PALETTE["pos"],
            "Cùng chiều giảm": theme.PALETTE["neg"],
            "Trung tính": theme.PALETTE["neu"],
            "Trái chiều": theme.PALETTE["warn"],
        }
        for ctx, g in valid.groupby("context"):
            fig.add_trace(
                go.Scatter(
                    x=g["diem_tb"],
                    y=g["doi_gia_%"],
                    mode="markers+text",
                    name=ctx,
                    text=g["symbol"],
                    textposition="top center",
                    marker=dict(
                        size=g["size_val"],
                        color=color_map.get(ctx, theme.PALETTE["primary"]),
                        line=dict(width=1.5, color="#FFFFFF"),
                    ),
                    hovertemplate=(
                        "<b>%{text}</b><br>"
                        "Cảm xúc TB: %{x:+.3f}<br>"
                        "Biến động giá: %{y:+.2f}%<extra></extra>"
                    ),
                )
            )
    fig.add_hline(y=0, line_dash="dash", line_color="#94A3B8", line_width=1)
    fig.add_vline(x=0, line_dash="dash", line_color="#94A3B8", line_width=1)
    fig.update_xaxes(range=[-1.05, 1.05])
    return theme.style_plotly(
        fig,
        height=295,
        xaxis_title="Cảm xúc TB (−1 đến +1)",
        yaxis_title="Đổi giá trong kỳ (%)",
    )


@st.cache_data(max_entries=16, show_spinner=False)
def _cached_state_analysis(
    news_min: pd.DataFrame,
    prices_min: pd.DataFrame,
    half_life_min: float,
) -> dict:
    """Tính tương quan cảm xúc tích lũy có cache để tránh chạy lại 5.000 hoán vị ở mỗi lượt làm mới."""
    sa_stats, _ = pl.state_analysis(
        news_min,
        prices_min,
        half_life_min=half_life_min,
        horizon=1,
    )
    return sa_stats


def render():
    news, _ = ui.load_news()
    prices = ui.load_prices()
    if not prices.empty and "close" in prices:
        prices = prices.assign(price=prices["close"].fillna(prices["price"]))

    # Tổng hợp theo từng mã (luôn tính từ cửa sổ hợp lệ đầu → cuối của chính mã đó)
    sym_sum = pl.symbol_summary(news, prices, symbols=selected)
    sym_sum["boi_canh"] = [
        _context_label(s, r) for s, r in zip(sym_sum["diem_tb"], sym_sum["doi_gia_%"])
    ]
    both_ready = int(sym_sum.dropna(subset=["diem_tb", "doi_gia_%"]).shape[0])

    # Tính trước nghiên cứu sự kiện trên toàn bộ danh sách mã để giữ chuẩn nhóm so sánh nội bộ
    baseline = st.session_state.get("ev_baseline", "floor")
    ev_all = (
        pl.event_study(news, prices, baseline=baseline)
        if (len(news) and len(prices))
        else pd.DataFrame()
    )
    matched_unique = int(ev_all["news_id"].nunique()) if len(ev_all) else 0
    total_unique_news = int(news["news_id"].nunique()) if len(news) else 0

    theme.kpi_row(
        [
            {
                "label": "Mã đủ giá & tin",
                "value": f"{both_ready} / {len(selected)}",
                "sub": "Sẵn sàng đối chiếu",
                "tone": "hist" if historical else "blue",
            },
            {
                "label": "Cửa sổ giá 1 phút",
                "value": f"{len(prices):,}",
                "sub": "Nguồn thực Alpaca IEX",
                "tone": "blue",
            },
            {
                "label": "Bài tin liên quan",
                "value": f"{total_unique_news:,}",
                "sub": f"{len(news):,} bản ghi tin × mã",
                "tone": "teal",
            },
            {
                "label": "Tin khớp trong phiên",
                "value": f"{matched_unique:,}",
                "sub": "Dùng cho đo 1 / 3 / 5 phút",
                "tone": "pos" if matched_unique > 0 else "warn",
            },
        ]
    )

    if prices.empty and news.empty:
        theme.empty_state(
            "Chưa có dữ liệu giá và tin tức để tích hợp",
            "Kiểm tra trạng thái thu thập ở Tổng quan hệ thống hoặc đổi khoảng lọc ở chế độ Lịch sử.",
        )
        return

    if historical:
        same_dir = int(sym_sum["boi_canh"].isin(["Cùng chiều tăng", "Cùng chiều giảm"]).sum())
        diff_dir = int((sym_sum["boi_canh"] == "Trái chiều").sum())
        bullets = []
        if both_ready:
            bullets.append(
                f"{both_ready}/{len(selected)} mã có đủ cặp giá–tin: "
                f"{same_dir} mã cùng chiều cảm xúc, {diff_dir} mã trái chiều."
            )
        bullets.append(
            f"Phạm vi giá: {_span_text(prices['timestamp'] if len(prices) else pd.Series(dtype='datetime64[ns, UTC]'))} · "
            f"Phạm vi tin: {_span_text(news['published_at'] if len(news) else pd.Series(dtype='datetime64[ns, UTC]'))} (giờ VN)."
        )
        if matched_unique == 0 and total_unique_news > 0:
            bullets.append("Chưa có tin trùng trực tiếp với cửa sổ giá liền kề trong phiên Mỹ.")
        theme.summary_box("Tóm tắt nhanh kỳ lịch sử", bullets)

    # ------------------------------------------------------------------
    # Phần 1: Tổng quan theo mã (gọn, vừa khung màn hình)
    # ------------------------------------------------------------------
    theme.section_heading(
        "Tổng quan cảm xúc & biến động giá theo mã",
        "Đổi giá tính từ cửa sổ hợp lệ đầu tiên đến cuối cùng của từng mã trong kỳ",
    )

    c_quad, c_tbl = st.columns([1.0, 1.35], gap="medium")
    with c_quad:
        if both_ready:
            st.plotly_chart(_quadrant_chart(sym_sum), width="stretch")
        else:
            theme.empty_state(
                "Chưa đủ cặp giá–tin cùng mã",
                "Cần mỗi mã có ít nhất 2 cửa sổ giá và 1 tin liên quan.",
            )
    with c_tbl:
        disp = sym_sum.rename(
            columns={
                "symbol": "Mã",
                "so_tin": "Tin",
                "diem_tb": "Cảm xúc TB",
                "ty_le_tich_cuc": "% tích cực",
                "doi_gia_%": "Đổi giá",
                "doi_gia_dieu_chinh_nhom_%": "So với nhóm",
                "boi_canh": "Bối cảnh",
            }
        )[["Mã", "Tin", "Cảm xúc TB", "% tích cực", "Đổi giá", "So với nhóm", "Bối cảnh"]]
        if len(disp):
            disp["% tích cực"] = disp["% tích cực"] * 100
        st.dataframe(
            disp,
            hide_index=True,
            width="stretch",
            column_config={
                "Cảm xúc TB": st.column_config.NumberColumn(format="%+.3f"),
                "% tích cực": st.column_config.NumberColumn(format="%.0f%%"),
                "Đổi giá": st.column_config.NumberColumn(format="%+.2f%%"),
                "So với nhóm": st.column_config.NumberColumn(format="%+.2f%%"),
            },
        )
        if len(selected) > 1:
            st.caption(
                "'So với nhóm' = đổi giá của mã trừ trung bình các mã còn lại trong danh sách (không phải chỉ số thị trường)."
            )

    # ------------------------------------------------------------------
    # Phần 2: Phân tích chi tiết gắn trực tiếp với bảng tổng quan trên
    # ------------------------------------------------------------------
    theme.section_heading("Phân tích chi tiết")
    tab_timeline, tab_event = st.tabs(
        [
            "Dòng thời gian (1 mã)",
            "Phản ứng sau tin (1 / 3 / 5 phút)",
        ]
    )

    with tab_timeline:
        t_sel, t_info = st.columns([0.85, 2.15], gap="medium")
        with t_sel:
            chart_sym = st.selectbox(
                "Chọn mã cổ phiếu",
                selected,
                key="merge_chart_symbol",
                label_visibility="collapsed",
            )
        p_sym = prices[prices["symbol"] == chart_sym] if len(prices) else prices
        n_sym = news[news["symbol"] == chart_sym] if len(news) else news
        with t_info:
            st.caption(
                f"**{chart_sym}** · Giá ({len(p_sym):,} cửa sổ): "
                f"{_span_text(p_sym['timestamp'] if len(p_sym) else pd.Series(dtype='datetime64[ns, UTC]'))} · "
                f"Tin ({len(n_sym):,} bài): "
                f"{_span_text(n_sym['published_at'] if len(n_sym) else pd.Series(dtype='datetime64[ns, UTC]'))} (giờ VN)"
            )
            if len(p_sym) and len(n_sym):
                if (
                    p_sym["timestamp"].max() < n_sym["published_at"].min()
                    or n_sym["published_at"].max() < p_sym["timestamp"].min()
                ):
                    st.caption(
                        "Giá và tin hiện nằm ở hai khung giờ tách biệt; biểu đồ giữ chung trục thời gian để phản ánh đúng độ lệch thực tế."
                    )

        st.plotly_chart(
            _combined_timeline_chart(chart_sym, prices, news),
            width="stretch",
            key=f"merge_timeline_{chart_sym}",
        )

    with tab_event:
        f1, f2 = st.columns([1.05, 1.45], gap="medium")
        choice = f1.selectbox("Phạm vi mã", [ALL, *selected], key="ev_symbol_choice")
        f2.radio(
            "Mốc giá cơ sở",
            ["floor", "next"],
            horizontal=True,
            key="ev_baseline",
            format_func=lambda b: (
                "Trước/đúng lúc tin (mặc định)"
                if b == "floor"
                else "Sau tin đầy đủ (kiểm tra độ nhạy)"
            ),
        )

        ev = ev_all[ev_all["symbol"] == choice] if (choice != ALL and len(ev_all)) else ev_all

        if ev.empty:
            theme.empty_state(
                "Chưa có cặp tin–giá khớp trực tiếp trong phiên",
                f"Giá: {_span_text(prices['timestamp'] if len(prices) else pd.Series(dtype='datetime64[ns, UTC]'))} · "
                f"Tin: {_span_text(news['published_at'] if len(news) else pd.Series(dtype='datetime64[ns, UTC]'))} (giờ VN). "
                "Bảng sẽ tự cập nhật khi có tin phát hành trong giờ giao dịch Mỹ (21:30–04:00 mùa đông, giờ VN).",
            )
        else:
            summary = pl.summarize_event_study(ev)
            means = ev.groupby("k")["excess"].mean()

            table = pd.DataFrame(
                {
                    "Sau tin (phút)": summary["k"] * ncfg.WINDOW_SECONDS // 60,
                    "Số cặp": summary["n"],
                    "Số cụm": summary["n_clusters"],
                    "Số phiên": summary["n_sessions"],
                    "Đúng chiều (cụm)": [
                        f"{int(h)}/{int(ns)}"
                        for h, ns in zip(summary["hits_cluster"], summary["n_signed_cluster"])
                    ],
                    "Lợi suất TB so nhóm (%)": summary["k"].map(means).round(4),
                    "Đủ mẫu": summary["enough_n"].map({True: "Đủ", False: "Chưa đủ"}),
                }
            )
            st.dataframe(table, hide_index=True, width="stretch")

            if not summary["enough_n"].all():
                st.warning(
                    f"Mẫu chưa đạt ngưỡng suy luận (≥ {ncfg.MIN_N_FOR_INFERENCE} cụm và ≥ {ncfg.MIN_SESSIONS_FOR_INFERENCE} phiên). "
                    "Số liệu hiện mang tính mô tả."
                )

            c_k, c_dl = st.columns([2.0, 1.0])
            k = c_k.radio(
                "Mốc thời gian biểu đồ",
                sorted(ev["k"].unique()),
                horizontal=True,
                format_func=lambda v: f"{v * ncfg.WINDOW_SECONDS // 60} phút",
            )
            export_ev = ev.copy()
            export_ev["published_at"] = ui.vn_time(pd.to_datetime(export_ev["published_at"], utc=True))
            slug = ui.range_slug()
            file_name = f"phan_ung_sau_tin_{baseline}_{slug}.csv" if slug else f"phan_ung_sau_tin_{baseline}.csv"
            with c_dl:
                st.download_button(
                    "Tải CSV sự kiện",
                    export_ev.to_csv(index=False).encode("utf-8-sig"),
                    file_name,
                    "text/csv",
                    width="stretch",
                )

            g = ev[ev["k"] == k]
            fig = px.scatter(
                g,
                x="score",
                y="excess",
                color="symbol",
                color_discrete_sequence=theme.SYMBOL_COLORS,
                labels={
                    "score": "Điểm cảm xúc FinBERT",
                    "excess": "Biến động so với nhóm (%)",
                    "symbol": "Mã",
                },
            )
            fig.add_hline(y=0, line_dash="dash", line_color="#94A3B8", line_width=1)
            fig.add_vline(x=0, line_dash="dash", line_color="#94A3B8", line_width=1)
            theme.style_plotly(
                fig,
                height=310,
                xaxis_title="Điểm cảm xúc FinBERT",
                yaxis_title="Biến động so với nhóm (%)",
            )
            st.plotly_chart(fig, width="stretch")

            with st.expander("Kiểm định thống kê & giới hạn suy luận"):
                adv_table = pd.DataFrame(
                    {
                        "Sau tin (phút)": summary["k"] * ncfg.WINDOW_SECONDS // 60,
                        "Spearman (cụm)": summary["spearman_cluster"].round(3),
                        "p hoán vị (cụm)": summary["p_perm_cluster"].round(3),
                        "p Bonferroni (cụm)": summary["p_bonf"].round(3),
                        "Số cụm": summary["n_clusters"],
                        "Số phiên": summary["n_sessions"],
                    }
                )
                st.dataframe(adv_table, hide_index=True, width="stretch")
                for line in pl.inference_limits(summary, int(ev["news_id"].nunique())):
                    st.markdown(f"- {line}")

    if len(selected) > 1 and len(prices) and len(news):
        with st.expander("Phân tích bổ sung: cảm xúc tích lũy theo cửa sổ (nâng cao)"):
            st.caption(
                "Đo tương quan giữa tổng điểm cảm xúc suy giảm theo thời gian và biến động giá điều chỉnh theo nhóm ở cửa sổ 1 phút kế tiếp."
            )
            half_life = st.slider("Chu kỳ bán rã cảm xúc (phút)", 5, 120, 30, step=5)
            news_cols = [c for c in ("symbol", "published_at", "score") if c in news.columns]
            price_cols = [c for c in ("symbol", "timestamp", "price", "data_source") if c in prices.columns]
            sa_stats = _cached_state_analysis(
                news[news_cols].copy(),
                prices[price_cols].copy(),
                float(half_life),
            )
            if sa_stats.get("n", 0) == 0:
                st.caption("Chưa đủ cửa sổ giá của ít nhất 2 mã để tính chỉ số này.")
            else:
                theme.kpi_row(
                    [
                        {"label": "Cặp (mã × cửa sổ)", "value": f"{sa_stats['n']:,}", "tone": "default"},
                        {"label": "Spearman", "value": f"{sa_stats['spearman']:.3f}" if pd.notna(sa_stats.get("spearman")) else "—", "tone": "default"},
                        {"label": "Pearson", "value": f"{sa_stats['pearson']:.3f}" if pd.notna(sa_stats.get("pearson")) else "—", "tone": "default"},
                        {"label": "p hoán vị", "value": f"{sa_stats['p_perm']:.3f}" if pd.notna(sa_stats.get("p_perm")) else "—", "tone": "default"},
                    ]
                )

    st.caption(
        "Lưu ý: Kết quả chỉ mô tả mối liên hệ trong dữ liệu thực quan sát, không chứng minh quan hệ nhân quả hay khả năng dự báo giá."
    )


ui.live(render)
