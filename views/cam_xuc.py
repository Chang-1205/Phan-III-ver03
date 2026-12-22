import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from modules import theme, ui
from modules.sentiment import config as ncfg

all_symbols = ui.symbols()
historical = ui.is_historical()

RELEVANCE_LABELS = {
    "headline": "Tiêu đề nhắc đến công ty",
    "summary": "Tóm tắt nhắc đến công ty",
    "tag": "Chỉ được gắn mã",
}

theme.page_header(
    "Cảm xúc tin tức tài chính",
    "Luồng thu thập tin: Nguồn mở (Alpaca / Yahoo RSS) → Redpanda → FinBERT (tiếng Anh) → SQLite. Công thức: Điểm = P(Tích cực) − P(Tiêu cực) ∈ [−1, +1].",
    part="IIIB",
    historical=historical,
    range_text=ui.range_label(),
)

if historical:
    c1, c2 = st.columns([1.15, 1.35])
    sym_filter = c1.multiselect("Mã cổ phiếu hiển thị", all_symbols, default=all_symbols)
    labels = c2.multiselect(
        "Lọc loại cảm xúc",
        list(ui.LABELS),
        default=list(ui.LABELS),
        format_func=ui.LABELS.get,
        help="Lọc đồng bộ cả biểu đồ phân bố, điểm cảm xúc theo thời gian, bảng tin và file CSV tải về.",
    )
    hours = 0
else:
    c1, c2, c3 = st.columns([0.85, 1.05, 1.1])
    hours = c1.selectbox(
        "Khung thời gian gần nhất",
        [6, 24, 72, 168],
        index=1,
        format_func={
            6: "6 giờ qua",
            24: "24 giờ qua",
            72: "3 ngày qua",
            168: "7 ngày qua",
        }.get,
        help="Chế độ Trực tiếp chỉ hiển thị tin gần đây. Để tra cứu theo ngày hoặc khung giờ tùy chọn, hãy chuyển sang chế độ Lịch sử ở thanh bên.",
    )
    sym_filter = c2.multiselect("Mã cổ phiếu hiển thị", all_symbols, default=all_symbols)
    labels = c3.multiselect(
        "Lọc loại cảm xúc",
        list(ui.LABELS),
        default=list(ui.LABELS),
        format_func=ui.LABELS.get,
        help="Lọc đồng bộ cả biểu đồ phân bố, điểm cảm xúc theo thời gian, bảng tin và file CSV tải về.",
    )


def _timeline_chart(news: pd.DataFrame, active_labels: list[str]) -> go.Figure:
    fig = go.Figure()
    for key in active_labels:
        name = ui.LABELS[key]
        m = news[news["label"] == key]
        if m.empty:
            continue
        fig.add_trace(
            go.Scatter(
                x=ui.vn_time(m["published_at"]),
                y=m["score"],
                name=name,
                mode="markers",
                text=m["symbol"] + " · " + m["headline"].fillna(""),
                hovertemplate="%{text}<br>Thời điểm: %{x|%H:%M %d/%m}<br>Điểm: %{y:+.3f}<extra></extra>",
                marker=dict(
                    size=10,
                    symbol="diamond",
                    color=ui.COLORS[key],
                    line=dict(width=1, color="#FFFFFF"),
                ),
            )
        )
    fig.add_hline(y=0, line_dash="dash", line_color="#94A3B8", line_width=1.2)
    fig.update_yaxes(range=[-1.08, 1.08])
    return theme.style_plotly(
        fig,
        height=320,
        xaxis_title="Thời điểm công bố (giờ VN)",
        yaxis_title="Điểm cảm xúc FinBERT",
    )


def _mean_score_bar(stats: pd.DataFrame) -> go.Figure:
    """Biểu đồ thanh ngang điểm cảm xúc FinBERT trung bình theo mã (−1 đến +1)."""
    valid = stats.dropna(subset=["Điểm TB"]).sort_values("Điểm TB", ascending=True)
    fig = go.Figure()
    if not valid.empty:
        colors = [
            ui.COLORS["positive"] if v > 0.05
            else ui.COLORS["negative"] if v < -0.05
            else ui.COLORS["neutral"]
            for v in valid["Điểm TB"]
        ]
        fig.add_trace(
            go.Bar(
                x=valid["Điểm TB"],
                y=valid["Mã"],
                orientation="h",
                marker_color=colors,
                text=[f"{v:+.2f}" for v in valid["Điểm TB"]],
                textposition="outside",
                customdata=valid["Số tin"],
                hovertemplate=(
                    "<b>%{y}</b><br>Điểm TB: %{x:+.3f}<br>"
                    "Số tin: %{customdata}<extra></extra>"
                ),
            )
        )
    fig.add_vline(x=0, line_dash="dash", line_color="#94A3B8", line_width=1.1)
    fig.update_xaxes(
        range=[-1.28, 1.28],
        tickvals=[-1.0, -0.5, 0.0, 0.5, 1.0],
        ticktext=["−1.0", "−0.5", "0", "+0.5", "+1.0"],
    )
    return theme.style_plotly(
        fig,
        height=275,
        xaxis_title="Điểm cảm xúc TB (−1 đến +1)",
        yaxis_title="",
        legend_top=False,
    )


def render():
    news_all, unrelated_all = ui.load_news()
    news = news_all.copy()
    unrelated = unrelated_all.copy()

    if not historical and hours:
        cutoff = pd.Timestamp.now(tz="UTC") - pd.Timedelta(hours=hours)
        if len(news):
            news = news[news["published_at"] >= cutoff].copy()
        if len(unrelated):
            unrelated = unrelated[unrelated["published_at"] >= cutoff].copy()

    if len(news):
        news = news[news["symbol"].isin(sym_filter)].copy()
    if len(unrelated):
        unrelated = unrelated[unrelated["symbol"].isin(sym_filter)].copy()

    if news.empty:
        latest_hint = ""
        if not historical and not news_all.empty:
            latest_ms = news_all["published_at"].max().timestamp() * 1000
            latest_hint = (
                f" Tin gần nhất đang lưu là {ui.vn_text(latest_ms)} (giờ VN). "
                "Hãy chọn khung dài hơn (3–7 ngày) hoặc chuyển sang chế độ Lịch sử."
            )
        elif historical:
            latest_hint = f" Khoảng lọc hiện tại: {ui.range_label()}."
        theme.empty_state(
            "Chưa có tin tức FinBERT trong khoảng đã chọn",
            "Không có bản ghi phù hợp với bộ lọc hiện tại." + latest_hint,
        )
        return

    worker = ncfg.read_status(ncfg.FINBERT_STATUS)
    n_total = len(news)
    n_pos = int((news["label"] == "positive").sum())
    n_neu = int((news["label"] == "neutral").sum())
    n_neg = int((news["label"] == "negative").sum())
    avg_score = float(news["score"].mean())

    # 1. Thẻ chỉ số định lượng (luôn phản ánh toàn bộ 3 nhãn trong khung thời gian để giữ đúng tỷ trọng)
    theme.kpi_row(
        [
            {"label": "Tin liên quan (tin × mã)", "value": f"{n_total:,}", "sub": f"{news['news_id'].nunique():,} bài duy nhất" if "news_id" in news else "", "tone": "hist" if historical else "teal"},
            {"label": "Tích cực", "value": f"{n_pos:,}", "sub": f"{n_pos / n_total * 100:.1f}%", "tone": "pos"},
            {"label": "Trung tính", "value": f"{n_neu:,}", "sub": f"{n_neu / n_total * 100:.1f}%", "tone": "default"},
            {"label": "Tiêu cực", "value": f"{n_neg:,}", "sub": f"{n_neg / n_total * 100:.1f}%", "tone": "neg"},
            {
                "label": "Điểm cảm xúc trung bình",
                "value": f"{avg_score:+.3f}",
                "sub": "Thang điểm −1 đến +1",
                "tone": "pos" if avg_score > 0.05 else "neg" if avg_score < -0.05 else "default",
            },
        ]
    )

    if historical:
        collected_cnt = int(news["collected_at"].notna().sum()) if "collected_at" in news else 0
        meta_note = (
            f"Lọc theo ngày công bố (`published_at`) · Có `collected_at`: {collected_cnt:,}/{n_total:,} · "
            f"Loại trừ {len(unrelated):,} bản ghi chỉ gắn mã."
        )
    else:
        meta_note = (
            f"Không tính vào thống kê chính: {len(unrelated):,} tin chỉ gắn mã, "
            f"{worker.get('skipped_language', 0):,} tin ngoài tiếng Anh, "
            f"{worker.get('dead_lettered', 0):,} tin lỗi."
        )
    st.caption(meta_note)

    if not labels:
        theme.empty_state(
            "Chưa chọn loại cảm xúc",
            "Chọn ít nhất một nhãn (Tích cực, Trung tính hoặc Tiêu cực) ở ô Lọc loại cảm xúc để hiển thị biểu đồ và danh sách tin.",
        )
        return

    filtered_news = news[news["label"].isin(labels)].copy()
    if len(labels) < len(ui.LABELS):
        chosen_txt = ", ".join(ui.LABELS[k] for k in labels)
        st.caption(
            f"Đang lọc hiển thị ({len(filtered_news):,}/{n_total:,} bản ghi) theo nhãn: **{chosen_txt}**. "
            "Thẻ KPI phía trên vẫn giữ tỷ trọng toàn bộ 3 nhãn của khung thời gian."
        )

    if filtered_news.empty:
        theme.empty_state(
            "Không có tin nào khớp nhãn cảm xúc đã chọn",
            "Thử chọn thêm nhãn khác hoặc mở rộng khung thời gian.",
        )
        return

    # 2. Phân bố số lượng theo nhãn + Điểm cảm xúc TB theo mã (thay biểu đồ tròn trùng lặp KPI)
    theme.section_heading(
        "Phân bố & điểm cảm xúc theo mã cổ phiếu",
        "Trái: số lượng tin theo nhãn · Phải: điểm trung bình nghiêng tích cực (+) hay tiêu cực (−)",
    )

    stats = pd.DataFrame(
        [
            {
                "Mã": sym,
                "Số tin": int((filtered_news["symbol"] == sym).sum()),
                **{
                    ui.LABELS[key]: int(((filtered_news["symbol"] == sym) & (filtered_news["label"] == key)).sum())
                    for key in labels
                },
                "Điểm TB": filtered_news.loc[filtered_news["symbol"] == sym, "score"].mean(),
            }
            for sym in sym_filter
        ]
    )

    c_bar, c_score = st.columns([1.25, 1.0], gap="medium")
    with c_bar:
        st.caption("**Số lượng tin theo nhãn cảm xúc**")
        dist = go.Figure()
        for key in labels:
            name = ui.LABELS[key]
            dist.add_trace(
                go.Bar(
                    name=name,
                    x=stats["Mã"],
                    y=stats[name],
                    marker_color=ui.COLORS[key],
                )
            )
        dist.update_layout(barmode="stack", showlegend=True)
        theme.style_plotly(dist, height=275, yaxis_title="Số bản ghi", xaxis_title="")
        st.plotly_chart(dist, width="stretch", key="sentiment_dist")
    with c_score:
        st.caption("**Điểm cảm xúc FinBERT trung bình theo mã**")
        st.plotly_chart(_mean_score_bar(stats), width="stretch", key="sentiment_mean_bar")

    st.dataframe(
        stats,
        hide_index=True,
        width="stretch",
        column_config={"Điểm TB": st.column_config.NumberColumn(format="%+.3f")},
    )

    # 3. Điểm cảm xúc theo thời gian (đồng bộ theo bộ lọc nhãn)
    theme.section_heading(
        "Điểm cảm xúc FinBERT theo thời gian",
        "Đường đứt nét tại mức 0 phân tách sắc thái tích cực và tiêu cực",
    )
    st.plotly_chart(_timeline_chart(filtered_news, labels), width="stretch", key="sentiment_timeline")

    # 4. Danh sách tin tức & xác suất mô hình FinBERT
    theme.section_heading("Danh sách tin tức và xác suất phân loại")

    columns = {
        "published_at": "Thời điểm công bố",
        "symbol": "Mã",
        "headline": "Tiêu đề",
        "label": "Nhãn",
        "score": "Điểm",
        "p_pos": "P(Tích cực)",
        "p_neu": "P(Trung tính)",
        "p_neg": "P(Tiêu cực)",
        "relevance": "Mức liên quan",
        "source": "Nguồn",
        "url": "Liên kết",
    }

    column_config = {
        "Điểm": st.column_config.NumberColumn(format="%+.3f"),
        "P(Tích cực)": st.column_config.ProgressColumn(min_value=0.0, max_value=1.0, format="%.3f"),
        "P(Trung tính)": st.column_config.ProgressColumn(min_value=0.0, max_value=1.0, format="%.3f"),
        "P(Tiêu cực)": st.column_config.ProgressColumn(min_value=0.0, max_value=1.0, format="%.3f"),
        "Liên kết": st.column_config.LinkColumn(display_text="Mở bài"),
    }

    filtered_unrelated = unrelated[unrelated["label"].isin(labels)].copy() if len(unrelated) else unrelated
    tag_section_label = (
        "Tin chỉ gắn mã (không tính vào thống kê chính)"
        if len(labels) == len(ui.LABELS)
        else f"Tin chỉ gắn mã (đã lọc {len(filtered_unrelated):,}/{len(unrelated):,})"
    )

    for title, data in (
        ("Tin liên quan đến doanh nghiệp", filtered_news),
        (tag_section_label, filtered_unrelated),
    ):
        if data.empty:
            st.caption(f"{title}: chưa có bản ghi.")
            continue

        t = data.sort_values("published_at", ascending=False).head(100).copy()
        t["published_at"] = ui.vn_time(t["published_at"])
        t["label"] = t["label"].map(ui.LABELS)
        t["relevance"] = t["relevance"].map(RELEVANCE_LABELS).fillna(t["relevance"])
        visible_columns = [col for col in columns if col in t.columns]

        with st.expander(f"{title} ({len(data):,})", expanded=title.startswith("Tin liên quan")):
            if len(data) > 100:
                st.caption(f"Hiển thị 100 tin mới nhất / tổng số {len(data):,} bản ghi.")
            st.dataframe(
                t[visible_columns].rename(columns=columns),
                hide_index=True,
                width="stretch",
                column_config=column_config,
            )

    filtered_export = filtered_news.sort_values("published_at", ascending=False).copy()
    if not filtered_export.empty:
        filtered_export["published_at"] = ui.vn_time(filtered_export["published_at"])
        if "collected_at" in filtered_export.columns:
            col_dt = pd.to_datetime(filtered_export["collected_at"], utc=True, errors="coerce")
            filtered_export["collected_at"] = ui.vn_time(col_dt)
        slug = ui.range_slug()
        file_name = f"cam_xuc_tin_tuc_{slug}.csv" if slug else "cam_xuc_tin_tuc.csv"
        st.download_button(
            "Tải kết quả cảm xúc (CSV)",
            filtered_export.to_csv(index=False).encode("utf-8-sig"),
            file_name,
            "text/csv",
        )


ui.live(render)
