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
    "Tích hợp tin tức và giá cổ phiếu",
    "Kết hợp luồng giá (III.A) và cảm xúc tin tức (III.B) để quan sát bối cảnh biến động và phản ứng ngắn hạn quanh thời điểm ra tin.",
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
        return "Cảm xúc trung tính"
    return "Trái chiều"


def _combined_timeline_chart(sym: str, prices: pd.DataFrame, news: pd.DataFrame) -> go.Figure:
    """Biểu đồ hai tầng đồng bộ trục thời gian: Giá đóng cửa sổ 1 phút và điểm cảm xúc từng tin."""
    p = prices[prices["symbol"] == sym].sort_values("timestamp") if len(prices) else prices
    n = news[news["symbol"] == sym].sort_values("published_at") if len(news) else news

    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.10,
        row_heights=[0.58, 0.42],
        subplot_titles=(
            f"Giá đóng cửa sổ 1 phút — {sym} (USD)",
            f"Điểm cảm xúc FinBERT từng tin — {sym}",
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
                marker=dict(size=4),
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
                    hovertemplate="%{text}<br>Thời điểm: %{x|%H:%M %d/%m}<br>Điểm: %{y:+.3f}<extra></extra>",
                    marker=dict(
                        size=10,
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
                font=dict(color="#64748B", size=13),
            )

    theme.style_plotly(fig, height=500, legend_top=True)
    fig.update_xaxes(title_text="Thời gian (giờ VN)", row=2, col=1)
    return fig


def _quadrant_chart(summary_df: pd.DataFrame) -> go.Figure:
    """Ma trận góc phần tư: Điểm cảm xúc TB (trục X) vs Biến động giá % (trục Y)."""
    valid = summary_df.dropna(subset=["diem_tb", "doi_gia_%"]).copy()
    fig = go.Figure()
    if not valid.empty:
        valid["size_val"] = valid["so_tin"].clip(lower=1) * 6 + 14
        valid["context"] = [
            _context_label(s, r) for s, r in zip(valid["diem_tb"], valid["doi_gia_%"])
        ]
        color_map = {
            "Cùng chiều tăng": theme.PALETTE["pos"],
            "Cùng chiều giảm": theme.PALETTE["neg"],
            "Cảm xúc trung tính": theme.PALETTE["neu"],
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
        height=340,
        xaxis_title="Điểm cảm xúc FinBERT trung bình (−1 đến +1)",
        yaxis_title="Biến động giá trong kỳ (%)",
    )


def render():
    news, _ = ui.load_news()
    prices = ui.load_prices()
    if not prices.empty and "close" in prices:
        prices = prices.assign(price=prices["close"].fillna(prices["price"]))

    # Tổng hợp theo từng mã (luôn hữu ích kể cả khi tin đăng ngoài phiên giao dịch)
    sym_sum = pl.symbol_summary(news, prices, symbols=selected)
    sym_sum["boi_canh"] = [
        _context_label(s, r) for s, r in zip(sym_sum["diem_tb"], sym_sum["doi_gia_%"])
    ]
    both_ready = int(sym_sum.dropna(subset=["diem_tb", "doi_gia_%"]).shape[0])

    # Tính trước nghiên cứu sự kiện trên toàn bộ nhóm mã để giữ chuẩn so sánh nội bộ
    baseline = st.session_state.get("ev_baseline", "floor")
    ev_all = pl.event_study(news, prices, baseline=baseline) if (len(news) and len(prices)) else pd.DataFrame()
    matched_unique = int(ev_all["news_id"].nunique()) if len(ev_all) else 0
    total_unique_news = int(news["news_id"].nunique()) if len(news) else 0

    theme.kpi_row(
        [
            {
                "label": "Mã có đủ giá & tin",
                "value": f"{both_ready} / {len(selected)}",
                "sub": "Sẵn sàng đối chiếu tổng quan",
                "tone": "hist" if historical else "blue",
            },
            {
                "label": "Cửa sổ giá 1 phút (III.A)",
                "value": f"{len(prices):,}",
                "sub": "Chỉ dữ liệu trực tiếp Alpaca IEX",
                "tone": "blue",
            },
            {
                "label": "Bài tin liên quan (III.B)",
                "value": f"{total_unique_news:,}",
                "sub": f"{len(news):,} bản ghi tin × mã",
                "tone": "teal",
            },
            {
                "label": "Tin ghép trực tiếp trong phiên",
                "value": f"{matched_unique:,}",
                "sub": "Dùng cho đo phản ứng 1 / 3 / 5 phút",
                "tone": "pos" if matched_unique > 0 else "warn",
            },
        ]
    )

    if historical:
        bullets = []
        same_dir = int(sym_sum["boi_canh"].isin(["Cùng chiều tăng", "Cùng chiều giảm"]).sum())
        diff_dir = int((sym_sum["boi_canh"] == "Trái chiều").sum())
        if both_ready:
            bullets.append(
                f"Trong {both_ready} mã có đủ cả dữ liệu giá và tin tức: "
                f"{same_dir} mã diễn biến cùng chiều cảm xúc trung bình, {diff_dir} mã trái chiều."
            )
        if len(prices):
            bullets.append(
                f"Khung thời gian giá thực tế: {ui.vn_short(prices['timestamp'].min().timestamp() * 1000)} → "
                f"{ui.vn_short(prices['timestamp'].max().timestamp() * 1000)} (giờ VN)."
            )
        if len(news):
            bullets.append(
                f"Khung thời gian tin thực tế: {ui.vn_short(news['published_at'].min().timestamp() * 1000)} → "
                f"{ui.vn_short(news['published_at'].max().timestamp() * 1000)} (giờ VN)."
            )
        if matched_unique == 0 and total_unique_news > 0:
            bullets.append(
                "Chưa có bài tin nào trùng trực tiếp với khung giờ giao dịch có cửa sổ giá liền kề "
                "(thường do tin được đăng ngoài phiên Mỹ)."
            )
        theme.summary_box("Tóm tắt đối chiếu kỳ lịch sử", bullets)

    # ------------------------------------------------------------------
    # Phần 1: Bức tranh kết hợp theo mã (luôn dễ hiểu & hỗ trợ ra quyết định)
    # ------------------------------------------------------------------
    theme.section_heading(
        "1. Bức tranh kết hợp cảm xúc và biến động giá theo mã",
        "Hỗ trợ nhận diện nhanh mã có tin tích cực/tiêu cực đồng thuận hoặc phân kỳ so với diễn biến giá",
    )

    if prices.empty and news.empty:
        theme.empty_state(
            "Chưa có dữ liệu giá và tin tức để tích hợp",
            "Hãy kiểm tra dữ liệu đã thu thập ở trang Tổng quan hệ thống hoặc chọn khoảng ngày/giờ khác ở chế độ Lịch sử.",
        )
        return

    c_quad, c_tbl = st.columns([1.05, 1.35], gap="medium")
    with c_quad:
        if both_ready:
            st.plotly_chart(_quadrant_chart(sym_sum), width="stretch")
        else:
            theme.empty_state(
                "Chưa đủ cặp giá–tin cùng mã",
                "Cần mỗi mã có ít nhất 2 cửa sổ giá và 1 tin liên quan để vẽ ma trận góc phần tư.",
            )
    with c_tbl:
        disp = sym_sum.rename(
            columns={
                "symbol": "Mã",
                "so_tin": "Số tin",
                "diem_tb": "Cảm xúc TB",
                "ty_le_tich_cuc": "Tỷ lệ tích cực",
                "doi_gia_%": "Biến động giá",
                "doi_gia_dieu_chinh_nhom_%": "So với nhóm",
                "boi_canh": "Bối cảnh",
            }
        )[["Mã", "Số tin", "Cảm xúc TB", "Tỷ lệ tích cực", "Biến động giá", "So với nhóm", "Bối cảnh"]]
        if len(disp):
            disp["Tỷ lệ tích cực"] = disp["Tỷ lệ tích cực"] * 100
        st.dataframe(
            disp,
            hide_index=True,
            width="stretch",
            column_config={
                "Cảm xúc TB": st.column_config.NumberColumn(format="%+.3f"),
                "Tỷ lệ tích cực": st.column_config.NumberColumn(format="%.0f%%"),
                "Biến động giá": st.column_config.NumberColumn(format="%+.2f%%"),
                "So với nhóm": st.column_config.NumberColumn(format="%+.2f%%"),
            },
        )
        if len(selected) > 1:
            st.caption(
                "Cột 'So với nhóm' = biến động giá của mã trừ trung bình các mã còn lại trong danh sách "
                "(nhóm so sánh nội bộ, không phải chỉ số thị trường chung)."
            )

    # ------------------------------------------------------------------
    # Phần 2: Diễn biến giá và mốc tin tức trên cùng trục thời gian
    # ------------------------------------------------------------------
    theme.section_heading(
        "2. Dòng thời gian hợp nhất: giá và tin tức (1 mã)",
        "Quan sát trực quan thời điểm xuất hiện tin tức đặt cạnh đường giá 1 phút",
    )
    chart_sym = st.selectbox("Chọn mã cổ phiếu", selected, key="merge_chart_symbol")
    st.plotly_chart(
        _combined_timeline_chart(chart_sym, prices, news),
        width="stretch",
        key=f"merge_timeline_{chart_sym}",
    )

    # ------------------------------------------------------------------
    # Phần 3: Phản ứng giá sau tin trong phiên (Nghiên cứu sự kiện 1, 3, 5 phút)
    # ------------------------------------------------------------------
    theme.section_heading(
        "3. Phản ứng giá ngắn hạn sau tin trong phiên (1, 3 và 5 phút)",
        "Áp dụng cho các bài tin công bố trong giờ giao dịch Mỹ có đầy đủ cửa sổ giá kế tiếp",
    )

    choice = st.selectbox("Phạm vi mã phân tích sự kiện", [ALL, *selected], key="ev_symbol_choice")
    ev = ev_all[ev_all["symbol"] == choice] if (choice != ALL and len(ev_all)) else ev_all

    if ev.empty:
        price_span = (
            f"{ui.vn_short(prices['timestamp'].min().timestamp() * 1000)} → "
            f"{ui.vn_short(prices['timestamp'].max().timestamp() * 1000)}"
            if len(prices) else "chưa có"
        )
        news_span = (
            f"{ui.vn_short(news['published_at'].min().timestamp() * 1000)} → "
            f"{ui.vn_short(news['published_at'].max().timestamp() * 1000)}"
            if len(news) else "chưa có"
        )
        theme.empty_state(
            "Chưa có cặp tin–giá trùng trực tiếp trong phiên để đo phản ứng 1/3/5 phút",
            f"Phạm vi giá hiện tại: {price_span} · Phạm vi tin hiện tại: {news_span} (giờ VN). "
            "Khi tin được công bố trong giờ giao dịch Mỹ (21:30–04:00 mùa đông, giờ VN) và có cửa sổ giá liền kề, bảng này sẽ tự động cập nhật.",
        )
    else:
        summary = pl.summarize_event_study(ev)
        means = ev.groupby("k")["excess"].mean()

        table = pd.DataFrame(
            {
                "Sau tin (phút)": summary["k"] * ncfg.WINDOW_SECONDS // 60,
                "Số cặp tin–giá": summary["n"],
                "Số cụm độc lập": summary["n_clusters"],
                "Số phiên": summary["n_sessions"],
                "Đúng chiều (cụm)": [
                    f"{int(h)}/{int(ns)}"
                    for h, ns in zip(summary["hits_cluster"], summary["n_signed_cluster"])
                ],
                "Biến động TB so với nhóm (%)": summary["k"].map(means).round(4),
                "Đủ mẫu thống kê": summary["enough_n"].map({True: "Đủ", False: "Chưa đủ"}),
            }
        )
        st.dataframe(table, hide_index=True, width="stretch")

        if not summary["enough_n"].all():
            st.warning(
                f"Mẫu hiện tại chưa đủ ngưỡng suy luận thống kê "
                f"(cần ≥ {ncfg.MIN_N_FOR_INFERENCE} cụm độc lập và ≥ {ncfg.MIN_SESSIONS_FOR_INFERENCE} phiên). "
                "Các con số trên chỉ mang tính mô tả."
            )

        k = st.radio(
            "Chọn mốc thời gian xem biểu đồ phân tán",
            sorted(ev["k"].unique()),
            horizontal=True,
            format_func=lambda v: f"{v * ncfg.WINDOW_SECONDS // 60} phút sau tin",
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
                "excess": "Biến động giá điều chỉnh theo nhóm (%)",
                "symbol": "Mã",
            },
        )
        fig.add_hline(y=0, line_dash="dash", line_color="#94A3B8", line_width=1)
        fig.add_vline(x=0, line_dash="dash", line_color="#94A3B8", line_width=1)
        theme.style_plotly(
            fig,
            height=360,
            xaxis_title="Điểm cảm xúc FinBERT",
            yaxis_title="Biến động giá điều chỉnh theo nhóm (%)",
        )
        st.plotly_chart(fig, width="stretch")

        export_ev = ev.copy()
        export_ev["published_at"] = ui.vn_time(pd.to_datetime(export_ev["published_at"], utc=True))
        slug = ui.range_slug()
        file_name = f"nghien_cuu_su_kien_{baseline}_{slug}.csv" if slug else f"nghien_cuu_su_kien_{baseline}.csv"
        st.download_button(
            "Tải kết quả nghiên cứu sự kiện (CSV)",
            export_ev.to_csv(index=False).encode("utf-8-sig"),
            file_name,
            "text/csv",
        )

    # ------------------------------------------------------------------
    # Kiểm định học thuật nâng cao (thu gọn để giữ giao diện chính dễ hiểu)
    # ------------------------------------------------------------------
    with st.expander("Kiểm định thống kê nâng cao và giới hạn suy luận"):
        st.radio(
            "Chọn mốc giá cơ sở (kiểm tra độ nhạy)",
            ["floor", "next"],
            horizontal=True,
            key="ev_baseline",
            format_func=lambda b: (
                "Cửa sổ gần nhất trước/đúng lúc tin (mặc định)"
                if b == "floor"
                else "Cửa sổ đầy đủ ngay sau tin (loại giá trước tin)"
            ),
        )
        if not ev.empty:
            adv_summary = pl.summarize_event_study(ev)
            adv_table = pd.DataFrame(
                {
                    "Sau tin (phút)": adv_summary["k"] * ncfg.WINDOW_SECONDS // 60,
                    "Spearman (cụm)": adv_summary["spearman_cluster"].round(3),
                    "p-value hoán vị (cụm)": adv_summary["p_perm_cluster"].round(3),
                    "p-value Bonferroni (cụm)": adv_summary["p_bonf"].round(3),
                    "Số cụm": adv_summary["n_clusters"],
                    "Số phiên": adv_summary["n_sessions"],
                }
            )
            st.dataframe(adv_table, hide_index=True, width="stretch")
            for line in pl.inference_limits(adv_summary, int(ev["news_id"].nunique())):
                st.markdown(f"- {line}")
        else:
            st.caption("Chưa có cặp tin–giá trong phiên để tính các chỉ số kiểm định thống kê.")

        if len(selected) > 1:
            st.divider()
            st.markdown("**Cảm xúc tích lũy và biến động giá cửa sổ kế tiếp**")
            half_life = st.slider("Chu kỳ bán rã cảm xúc (phút)", 5, 120, 30, step=5)
            sa_stats, sa_panel = pl.state_analysis(news, prices, half_life_min=float(half_life), horizon=1)
            if sa_stats.get("n", 0) == 0:
                st.caption("Chưa đủ cửa sổ giá của ít nhất 2 mã để tính chỉ số cảm xúc tích lũy.")
            else:
                theme.kpi_row(
                    [
                        {"label": "Số cặp (mã × cửa sổ)", "value": f"{sa_stats['n']:,}", "tone": "default"},
                        {"label": "Hệ số Spearman", "value": f"{sa_stats['spearman']:.3f}" if pd.notna(sa_stats.get("spearman")) else "—", "tone": "default"},
                        {"label": "Hệ số Pearson", "value": f"{sa_stats['pearson']:.3f}" if pd.notna(sa_stats.get("pearson")) else "—", "tone": "default"},
                        {"label": "p-value hoán vị", "value": f"{sa_stats['p_perm']:.3f}" if pd.notna(sa_stats.get("p_perm")) else "—", "tone": "default"},
                    ]
                )

    st.caption(
        "Lưu ý khoa học: mọi kết quả tích hợp chỉ phản ánh mối liên hệ mô tả trong dữ liệu quan sát, "
        "không chứng minh quan hệ nhân quả và không phải mô hình dự báo giá cổ phiếu."
    )


ui.live(render)
