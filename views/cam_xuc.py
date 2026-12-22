
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

from modules import ui
from modules.sentiment import config as ncfg


all_symbols = ui.symbols()

RELEVANCE_LABELS = {
    "headline": "Tiêu đề nhắc đến công ty",
    "summary": "Tóm tắt nhắc đến công ty",
    "tag": "Chỉ được gắn mã",
}


historical = ui.is_historical()

st.caption(
    "Mô hình phân tích: FinBERT (văn bản tiếng Anh). "
    "Điểm cảm xúc = P(Tích cực) − P(Tiêu cực), "
    "nằm trong khoảng −1 đến +1. "
    "Thời gian hiển thị theo giờ Việt Nam."
)

if historical:
    st.info(
        f"Chế độ Historical: đang lọc tin FinBERT theo `published_at` trong khoảng "
        f"{ui.range_label()} (giờ VN). Bảng `news_scored` chưa có `collected_at` tin cậy "
        "nên chưa thể tái dựng chính xác những tin hệ thống đã biết tại một thời điểm trong quá khứ."
    )
    hours = 0
    labels = st.multiselect(
        "Loại cảm xúc trong danh sách",
        list(ui.LABELS),
        default=list(ui.LABELS),
        format_func=ui.LABELS.get,
    )
else:
    a, b = st.columns(2)

    hours = a.selectbox(
        "Khoảng tin",
        [6, 24, 72, 0],
        index=1,
        format_func=lambda h: f"{h} giờ qua" if h else "Tất cả",
    )

    labels = b.multiselect(
        "Loại cảm xúc trong danh sách",
        list(ui.LABELS),
        default=list(ui.LABELS),
        format_func=ui.LABELS.get,
    )


def chart(sym, prices, news):
    """
    Cùng một cấu trúc biểu đồ cho mọi mã:
    - Biểu đồ giá ở trên.
    - Biểu đồ cảm xúc ở dưới.
    Nếu thiếu dữ liệu, vẫn giữ trục và chú giải.
    """

    p = prices[prices["symbol"] == sym]
    n = news[news["symbol"] == sym]

    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.12,
        subplot_titles=(
            "Giá đóng cửa sổ 1 phút (USD)",
            "Điểm cảm xúc từng tin",
        ),
    )

    x = ui.vn_time(p["timestamp"]) if len(p) else []

    fig.add_trace(
        go.Scatter(
            x=x,
            y=p["price"],
            name="Giá",
            mode="lines+markers",
            line_color="#2563eb",
        ),
        row=1,
        col=1,
    )

    for key, name in ui.LABELS.items():
        m = n[n["label"] == key]

        fig.add_trace(
            go.Scatter(
                x=(
                    ui.vn_time(m["published_at"])
                    if len(m)
                    else [None]
                ),
                y=m["score"] if len(m) else [None],
                name=name,
                mode="markers",
                text=m["headline"] if len(m) else None,
                marker=dict(
                    size=11,
                    symbol="diamond",
                    color=ui.COLORS[key],
                ),
            ),
            row=2,
            col=1,
        )

    for row, empty, message in (
        (1, p.empty, "Chưa có dữ liệu giá"),
        (2, n.empty, "Chưa có dữ liệu cảm xúc"),
    ):
        if empty:
            axis = "" if row == 1 else "2"

            fig.add_annotation(
                text=message,
                x=0.5,
                y=0.5,
                xref=f"x{axis} domain",
                yref=f"y{axis} domain",
                showarrow=False,
            )

    fig.update_yaxes(
        range=[-1.1, 1.1],
        row=2,
        col=1,
    )

    fig.update_layout(
        height=520,
        showlegend=True,
        legend_orientation="h",
        margin=dict(t=40, b=10),
    )

    return fig


def render():
    news, unrelated = ui.load_news()
    prices = ui.load_prices()

    if hours and not historical:
        cutoff = pd.Timestamp.now(tz="UTC") - pd.Timedelta(hours=hours)
        if len(news):
            news = news[news["published_at"] >= cutoff].copy()
        if len(unrelated):
            unrelated = unrelated[unrelated["published_at"] >= cutoff].copy()

    if news.empty:
        news = pd.DataFrame(
            columns=[
                "symbol",
                "published_at",
                "label",
                "score",
                "headline",
                "source",
                "url",
                "relevance",
                "p_pos",
                "p_neu",
                "p_neg",
            ]
        )

    worker = ncfg.read_status(ncfg.FINBERT_STATUS)

    # ---------------------------------------------------------
    # 1. Thống kê tổng quan
    # ---------------------------------------------------------

    cols = st.columns(5)

    cols[0].metric(
        "Tin liên quan",
        len(news),
    )

    for col, (key, name) in zip(cols[1:4], ui.LABELS.items()):
        col.metric(
            name,
            int((news["label"] == key).sum()),
        )

    cols[4].metric(
        "Điểm cảm xúc trung bình",
        f"{news['score'].mean():+.2f}" if len(news) else "Chưa có",
    )

    if historical:
        st.caption(
            f"Không tính vào thống kê cảm xúc: {len(unrelated)} bản ghi "
            "chỉ được gắn mã (tag) trong khoảng ngày đã chọn."
        )
        st.caption(
            "Số đếm ngôn ngữ bị bỏ qua / tin lỗi của FinBERT Worker chỉ thuộc "
            "phiên chạy hiện tại nên không cộng vào thống kê Historical."
        )
    else:
        st.caption(
            f"Không tính vào thống kê cảm xúc: {len(unrelated)} bản ghi "
            "chỉ được gắn mã nhưng không nhắc đến công ty; "
            f"{worker.get('skipped_language', 0)} bản ghi ngoài phạm vi "
            "ngôn ngữ tiếng Anh và "
            f"{worker.get('dead_lettered', 0)} tin lỗi chưa phân tích được "
            "(theo trạng thái Worker)."
        )

    # ---------------------------------------------------------
    # 2. Thống kê theo mã cổ phiếu
    # ---------------------------------------------------------

    stats = pd.DataFrame(
        [
            {
                "Mã": sym,
                "Số tin": int((news["symbol"] == sym).sum()),
                **{
                    name: int(
                        (
                            (news["symbol"] == sym)
                            & (news["label"] == key)
                        ).sum()
                    )
                    for key, name in ui.LABELS.items()
                },
                "Điểm trung bình": news.loc[
                    news["symbol"] == sym,
                    "score",
                ].mean(),
            }
            for sym in all_symbols
        ]
    )

    st.subheader("Thống kê cảm xúc theo mã cổ phiếu")
    st.dataframe(
        stats,
        hide_index=True,
        width="stretch",
    )

    # ---------------------------------------------------------
    # 3. Biểu đồ giá và cảm xúc
    # ---------------------------------------------------------

    st.subheader("Giá cổ phiếu và cảm xúc tin tức theo thời gian")

    if not historical and len(news) and len(prices):
        prices = prices[
            prices["timestamp"]
            >= news["published_at"].min() - pd.Timedelta(hours=1)
        ]

    sym = st.selectbox(
        "Mã cổ phiếu xem biểu đồ",
        all_symbols,
        key="chart_symbol",
    )

    st.plotly_chart(
        chart(sym, prices, news),
        width="stretch",
        key=f"chart_{sym}",
    )

    # ---------------------------------------------------------
    # 4. Danh sách tin và xác suất FinBERT
    # ---------------------------------------------------------

    st.subheader("Danh sách tin tức và kết quả phân tích")

    columns = {
        "published_at": "Thời điểm công bố",
        "symbol": "Mã",
        "headline": "Tiêu đề",
        "label": "Cảm xúc",
        "score": "Điểm cảm xúc",
        "p_pos": "P(Tích cực)",
        "p_neu": "P(Trung tính)",
        "p_neg": "P(Tiêu cực)",
        "relevance": "Mức độ liên quan",
        "source": "Nguồn",
        "url": "Liên kết",
    }

    column_config = {
        "Điểm cảm xúc": st.column_config.NumberColumn(
            format="%+.3f",
        ),
        "P(Tích cực)": st.column_config.NumberColumn(
            format="%.3f",
        ),
        "P(Trung tính)": st.column_config.NumberColumn(
            format="%.3f",
        ),
        "P(Tiêu cực)": st.column_config.NumberColumn(
            format="%.3f",
        ),
        "Liên kết": st.column_config.LinkColumn(
            display_text="Mở bài",
        ),
    }

    for title, data in (
        (
            "Tin có nội dung liên quan đến doanh nghiệp",
            news[news["label"].isin(labels)],
        ),
        (
            "Tin chỉ được gắn mã (không tính vào thống kê chính)",
            unrelated,
        ),
    ):
        if data.empty:
            st.caption(f"{title}: chưa có.")
            continue

        t = data.sort_values(
            "published_at",
            ascending=False,
        ).head(100).copy()

        t["published_at"] = ui.vn_time(t["published_at"])
        t["label"] = t["label"].map(ui.LABELS)
        t["relevance"] = (
            t["relevance"]
            .map(RELEVANCE_LABELS)
            .fillna(t["relevance"])
        )

        visible_columns = [
            col for col in columns
            if col in t.columns
        ]

        with st.expander(
            f"{title} ({len(data)})",
            expanded=title.startswith("Tin có"),
        ):
            st.dataframe(
                t[visible_columns].rename(columns=columns),
                hide_index=True,
                width="stretch",
                column_config=column_config,
            )


ui.live(render)
