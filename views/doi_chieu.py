
import pandas as pd
import plotly.express as px
import streamlit as st

from modules import ui
from modules.sentiment import config as ncfg, price_link as pl


selected = ui.symbols()
ALL = f"Tất cả {len(selected)} mã"
historical = ui.is_historical()

if historical:
    st.info(
        f"Chế độ Historical: Event Study được tính lại trên giá Live và tin FinBERT "
        f"thuộc khoảng {ui.range_label()} (giờ VN, không gồm Replay)."
    )
    st.caption(
        "Lưu ý biên thời gian: tin đăng sát cuối ngày kết thúc có thể thiếu cửa sổ giá "
        "sau tin (+1, +3, +5 phút) nếu nằm sang ngày kế tiếp. Tin tức được lọc theo `published_at`."
    )

st.caption(
    "Phân tích mối liên hệ giữa điểm cảm xúc tin tức và biến động giá. "
    "Mốc cơ sở là giá đóng cửa cửa sổ gần nhất không muộn hơn "
    "thời điểm công bố tin. Với mỗi chân trời 1, 3 hoặc 5 phút, "
    "giá được lấy tại cửa sổ đầu tiên kết thúc ở hoặc sau thời điểm "
    "công bố tin cộng với chân trời tương ứng."
)

if len(selected) > 1:
    st.caption(
        "Lợi suất của từng mã được điều chỉnh bằng cách trừ "
        "lợi suất trung bình của các mã còn lại trong danh sách theo dõi. "
        "Đây là nhóm cổ phiếu so sánh, không phải chỉ số thị trường."
    )
else:
    st.caption(
        "Chỉ theo dõi một mã nên sử dụng lợi suất thô; "
        "không có nhóm cổ phiếu so sánh để loại biến động chung."
    )

choice = st.selectbox(
    "Mã cổ phiếu",
    [ALL, *selected],
)


def render():
    news, _ = ui.load_news()
    prices = ui.load_prices()

    # Tính trên tất cả mã để giữ nhóm cổ phiếu so sánh,
    # sau đó mới lọc mã người dùng muốn xem.
    ev = pl.event_study(
        news,
        prices,
        baseline="floor",
    )

    if choice != ALL:
        ev = ev[ev["symbol"] == choice]

    a, b = st.columns(2)

    if choice != ALL:
        selected_news = news[news["symbol"] == choice]
    else:
        selected_news = news

    a.metric(
        "Tin liên quan",
        len(selected_news),
    )

    b.metric(
        "Tin ghép được với dữ liệu giá",
        ev["news_id"].nunique(),
    )

    if ev.empty:
        st.info(
            "Chưa có đủ dữ liệu để đối chiếu. "
            "Tin cần được công bố trong phiên giao dịch và hệ thống "
            "phải có dữ liệu giá ở các cửa sổ thời gian tương ứng."
        )
        return

    summary = pl.summarize_event_study(ev)

    means = ev.groupby("k")["excess"].mean()

    table = pd.DataFrame(
        {
            "Mốc mục tiêu sau tin (phút)": (
                summary["k"] * ncfg.WINDOW_SECONDS // 60
            ),
            "Số cụm độc lập": summary["n_clusters"],
            "Số phiên giao dịch": summary["n_sessions"],
            "Tương quan Spearman": (
                summary["spearman_cluster"].round(3)
            ),
            "Lợi suất điều chỉnh theo nhóm TB (%)": (
                summary["k"].map(means).round(4)
            ),
            "Giá trị p (Bonferroni)": (
                summary["p_bonf"].round(3)
            ),
            "Điều kiện mẫu": summary["enough_n"].map(
                {
                    True: "Đủ",
                    False: "Chưa đủ",
                }
            ),
        }
    )

    st.subheader("Kết quả phân tích theo thời điểm sau tin")

    st.dataframe(
        table,
        hide_index=True,
        width="stretch",
    )

    if not summary["enough_n"].all():
        st.warning(
            f"Mẫu chưa đủ điều kiện suy luận thống kê. "
            f"Cần ít nhất {ncfg.MIN_N_FOR_INFERENCE} cụm độc lập "
            f"và {ncfg.MIN_SESSIONS_FOR_INFERENCE} phiên giao dịch. "
            "Các kết quả hiện tại chỉ mang tính mô tả."
        )

    st.caption(
        "Một cụm độc lập được xác định theo cặp mã cổ phiếu × cửa sổ "
        "công bố tin. Các tin cùng mã trong cùng cửa sổ có thể dùng "
        "chung một kết quả biến động giá nên không được xem là "
        "các quan sát độc lập riêng biệt. "
        "Giá trị p sử dụng kiểm định hoán vị và hiệu chỉnh Bonferroni "
        "theo các chân trời phân tích."
    )

    st.caption(
        "Do dữ liệu giá được tổng hợp theo cửa sổ 1 phút, "
        "thời điểm giá quan sát có thể muộn hơn mốc mục tiêu "
        "một khoảng nhỏ, tối đa gần một cửa sổ. "
        "Kết quả phản ánh mối liên hệ trong dữ liệu quan sát, "
        "không chứng minh quan hệ nhân quả hay khả năng dự báo giá."
    )

    k = st.radio(
        "Chân trời phân tích biểu đồ phân tán",
        sorted(ev["k"].unique()),
        horizontal=True,
        format_func=lambda v: (
            f"{v * ncfg.WINDOW_SECONDS // 60} phút"
        ),
    )

    g = ev[ev["k"] == k]

    fig = px.scatter(
        g,
        x="score",
        y="excess",
        color="symbol",
        labels={
            "score": "Điểm cảm xúc FinBERT",
            "excess": "Lợi suất điều chỉnh theo nhóm (%)",
            "symbol": "Mã cổ phiếu",
        },
    )

    st.plotly_chart(
        fig,
        width="stretch",
    )


ui.live(render)
