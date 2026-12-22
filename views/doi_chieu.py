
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
baseline = st.radio(
    "Mốc cơ sở Event Study (kiểm tra độ nhạy)",
    ["floor", "next"],
    horizontal=True,
    format_func=lambda b: (
        "Cửa sổ trước/đúng lúc tin (floor — mặc định)"
        if b == "floor"
        else "Cửa sổ đầy đủ sau tin (next — loại giá trước tin)"
    ),
)


def render():
    news, _ = ui.load_news()
    prices = ui.load_prices()

    # Tính trên tất cả mã để giữ nhóm cổ phiếu so sánh,
    # sau đó mới lọc mã người dùng muốn xem.
    ev = pl.event_study(
        news,
        prices,
        baseline=baseline,
    )

    if choice != ALL:
        ev = ev[ev["symbol"] == choice]

    a, b, c = st.columns(3)

    selected_news = news[news["symbol"] == choice] if choice != ALL else news
    unique_news = int(selected_news["news_id"].nunique()) if len(selected_news) else 0
    matched_news = int(ev["news_id"].nunique()) if len(ev) else 0

    a.metric("Bài tin liên quan (duy nhất)", unique_news)
    b.metric("Bài tin ghép được với giá", matched_news)
    c.metric("Bản ghi (tin × mã)", len(selected_news))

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
            "Số cặp tin–giá": summary["n"],
            "Số cụm độc lập": summary["n_clusters"],
            "Số phiên giao dịch": summary["n_sessions"],
            "Spearman (cụm)": summary["spearman_cluster"].round(3),
            "Đúng hướng (cụm)": [
                f"{int(h)}/{int(ns)}" for h, ns in zip(summary["hits_cluster"], summary["n_signed_cluster"])
            ],
            "Lợi suất điều chỉnh TB (%)": summary["k"].map(means).round(4),
            "p hoán vị (cụm)": summary["p_perm_cluster"].round(3),
            "p Bonferroni (cụm)": summary["p_bonf"].round(3),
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

    with st.expander("Giới hạn suy luận thống kê (kèm số liệu hiện tại)"):
        for line in pl.inference_limits(summary, matched_news):
            st.markdown(f"- {line}")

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

    export_ev = ev.copy()
    export_ev["published_at"] = ui.vn_time(pd.to_datetime(export_ev["published_at"], utc=True))
    slug = ui.range_slug()
    file_name = f"event_study_{baseline}_{slug}.csv" if slug else f"event_study_{baseline}.csv"
    st.download_button(
        "Tải kết quả Event Study (CSV)",
        export_ev.to_csv(index=False).encode("utf-8-sig"),
        file_name,
        "text/csv",
    )

    if len(selected) > 1:
        with st.expander("Mở rộng: Cảm xúc tích luỹ và biến động giá cửa sổ kế tiếp"):
            half_life = st.slider("Chu kỳ bán rã cảm xúc (phút)", 5, 120, 30, step=5)
            sa_stats, sa_panel = pl.state_analysis(news, prices, half_life_min=float(half_life), horizon=1)
            if choice != ALL and not sa_panel.empty:
                sub = sa_panel[sa_panel["symbol"] == choice]
                st.caption(
                    f"Số cặp quan sát ({choice}): {len(sub):,} "
                    "(kiểm định tổng thể bên dưới tính trên toàn bộ nhóm mã)."
                )
            if sa_stats.get("n", 0) == 0:
                st.info("Chưa đủ cửa sổ giá của ít nhất 2 mã để tính chỉ số cảm xúc tích luỹ.")
            else:
                m1, m2, m3, m4 = st.columns(4)
                m1.metric("Số cặp (mã × cửa sổ)", f"{sa_stats['n']:,}")
                m2.metric("Spearman", f"{sa_stats['spearman']:.3f}" if pd.notna(sa_stats.get("spearman")) else "-")
                m3.metric("Pearson", f"{sa_stats['pearson']:.3f}" if pd.notna(sa_stats.get("pearson")) else "-")
                m4.metric("p hoán vị", f"{sa_stats['p_perm']:.3f}" if pd.notna(sa_stats.get("p_perm")) else "-")
                st.caption(
                    "Chỉ số tại mỗi cửa sổ chỉ dùng các tin đã công bố trước hoặc tại mốc đó "
                    "(không dùng thông tin tương lai). Đây là phân tích mô tả, không phải mô hình dự báo giá."
                )


ui.live(render)
