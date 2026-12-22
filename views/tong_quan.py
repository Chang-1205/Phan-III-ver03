import importlib.util
import sys

import streamlit as st

from modules import company, service_manager as sm, ui
from modules.data_pipeline import config as acfg
from modules.sentiment import config as ncfg

current = ui.symbols()

if msg := st.session_state.pop("notice", None):
    st.success(msg)

with st.form("symbols"):
    st.subheader("Cài đặt mã cổ phiếu theo dõi (sàn Mỹ)")

    typed = st.text_area(
        "Nhập mã, cách nhau bằng dấu phẩy hoặc khoảng trắng (1 đến 30 mã)",
        ", ".join(current),
        placeholder="Ví dụ: AAPL, GOOGL, KO",
        key="symbols_" + ",".join(current),
    )

    if st.form_submit_button("Lưu cài đặt", type="primary"):
        try:
            with st.spinner("Đang xác minh mã với Alpaca..."):
                saved = company.apply_symbols(
                    typed.replace(",", " ").replace(";", " ").split()
                )

                restart = [
                    n for n in ("finbert", "news")
                    if sm.state(n) != "stopped"
                ]

                if restart:
                    # Nạp lại danh sách mã mới để lọc tin tức.
                    sm.stop(restart)
                    sm.start(restart)

            st.session_state["notice"] = (
                f"Đã lưu {len(saved)} mã: " + ", ".join(saved)
            )
            st.rerun()

        except Exception as exc:
            st.error(str(exc))


if not sm.has_keys():
    st.warning(
        "Mở file `.env` trong VS Code, điền "
        "`ALPACA_API_KEY` và `ALPACA_API_SECRET`, rồi lưu file."
    )


b1, b2, _ = st.columns([1, 1, 3])

if b1.button("▶ Khởi động hệ thống", type="primary", width="stretch"):
    try:
        with st.spinner(
            "Đang khởi động Redpanda, Flink và các dịch vụ "
            "(lần đầu có thể mất vài phút)..."
        ):
            sm.start()

        st.success(
            "Đã gửi lệnh khởi động. "
            "Trạng thái cập nhật ở bảng bên dưới."
        )

    except Exception as exc:
        st.error(f"Không khởi động được: {exc}")


if b2.button("■ Dừng dịch vụ", width="stretch"):
    sm.stop()


if (
    importlib.util.find_spec("transformers") is None
    or importlib.util.find_spec("torch") is None
):
    st.warning("Máy chưa cài thư viện FinBERT.")

    if st.button("Cài thư viện FinBERT"):
        try:
            with st.spinner("Đang cài torch và transformers..."):
                sm.run(
                    [
                        sys.executable,
                        "-m",
                        "pip",
                        "install",
                        "-r",
                        "requirements-finbert.txt",
                    ],
                    1800,
                )

            st.success("Đã cài xong.")

        except Exception as exc:
            st.error(str(exc))


def render():
    prod, cons = (
        acfg.read_status(p)
        for p in (acfg.PRODUCER_STATUS, acfg.CONSUMER_STATUS)
    )

    coll, bert = (
        ncfg.read_status(p)
        for p in (ncfg.COLLECTOR_STATUS, ncfg.FINBERT_STATUS)
    )

    historical = ui.is_historical()
    all_prices = ui.load_prices(use_mode=False)
    all_news_rel, all_news_tag = ui.load_news(use_mode=False)

    if historical:
        bounds = ui.selected_utc_bounds()
        if bounds is not None:
            start_utc, end_utc = bounds
            prices = all_prices[
                (all_prices["timestamp"] >= start_utc)
                & (all_prices["timestamp"] < end_utc)
            ].copy() if len(all_prices) else all_prices
            news_rel = all_news_rel[
                (all_news_rel["published_at"] >= start_utc)
                & (all_news_rel["published_at"] < end_utc)
            ].copy() if len(all_news_rel) else all_news_rel
            news_tag = all_news_tag[
                (all_news_tag["published_at"] >= start_utc)
                & (all_news_tag["published_at"] < end_utc)
            ].copy() if len(all_news_tag) else all_news_tag
        else:
            prices = all_prices.iloc[0:0].copy()
            news_rel = all_news_rel.iloc[0:0].copy()
            news_tag = all_news_tag.iloc[0:0].copy()
    else:
        prices = all_prices
        news_rel, news_tag = all_news_rel, all_news_tag

    states = {n: sm.state(n) for n in sm.SERVICES}

    badge = {
        "running": "🟢 Đang chạy",
        "starting": "🟡 Đang khởi động",
        "stopped": "⚪ Đã dừng",
    }

    data = {
        "flink": f"{len(all_prices):,} cửa sổ giá Live đã lưu",
        "consumer": (
            f"Ghi gần nhất: {ui.vn_text(cons.get('last_written_ms'))}"
        ),
        "finbert": f"{len(all_news_rel) + len(all_news_tag):,} kết quả đã lưu",
        "news": f"{coll.get('sent', 0):,} tin trong lần chạy gần nhất",
        "producer": (
            f"{prod.get('sent', 0):,} giao dịch trong lần chạy gần nhất"
        ),
    }

    st.subheader(
        "Trạng thái dịch vụ hiện tại (Live)"
        if historical
        else "Trạng thái dịch vụ và dữ liệu thực nhận"
    )

    if historical:
        st.caption(
            "Bảng dưới đây luôn phản ánh trạng thái các dịch vụ Live đang chạy "
            "hoặc đã dừng tại thời điểm hiện tại, tách biệt với khoảng ngày Historical bên dưới."
        )

    rows = [
        {
            "Thành phần": "Redpanda",
            "Dịch vụ": badge[
                "running" if sm.broker_up() else "stopped"
            ],
            "Dữ liệu": "Trung gian truyền thông điệp",
        }
    ]

    rows += [
        {
            "Thành phần": sm.SERVICES[n][0],
            "Dịch vụ": badge[states[n]],
            "Dữ liệu": data[n],
        }
        for n in sm.SERVICES
    ]

    st.dataframe(rows, hide_index=True, width="stretch")

    if historical:
        st.subheader(f"Số liệu Historical ({ui.range_label()}, giờ VN)")
        st.caption(
            "Chỉ tính giá Live (không gồm Replay) và tin FinBERT không phải demo "
            "của các mã đang cấu hình. Tin tức được lọc theo `published_at`."
        )

    a, b, c, d = st.columns(4)

    a.metric(
        "Cửa sổ giá 1 phút" + (" (trong kỳ)" if historical else ""),
        f"{len(prices):,}",
    )

    b.metric(
        "Tin liên quan đã phân tích" + (" (trong kỳ)" if historical else ""),
        f"{news_rel['news_id'].nunique() if len(news_rel) else 0:,}",
    )

    c.metric(
        "Giá mới nhất trong kỳ (giờ VN)" if historical else "Giá mới nhất (giờ VN)",
        (
            ui.vn_text(prices["timestamp"].max().timestamp() * 1000)
            if len(prices)
            else "Chưa có"
        ),
    )

    d.metric(
        "Tin mới nhất trong kỳ (giờ VN)" if historical else "Tin mới nhất (giờ VN)",
        (
            ui.vn_text(news_rel["published_at"].max().timestamp() * 1000)
            if len(news_rel)
            else "Chưa có"
        ),
    )

    if len(news_tag):
        st.caption(
            f"Ngoài ra có {news_tag['news_id'].nunique():,} tin chỉ được gắn mã "
            "(tag) không tính vào thống kê cảm xúc chính."
        )

    if historical and (len(prices) or len(news_rel)):
        spans = []
        if len(prices):
            spans.append(
                f"Giá: {ui.vn_text(prices['timestamp'].min().timestamp() * 1000)} → "
                f"{ui.vn_text(prices['timestamp'].max().timestamp() * 1000)}"
            )
        if len(news_rel):
            spans.append(
                f"Tin: {ui.vn_text(news_rel['published_at'].min().timestamp() * 1000)} → "
                f"{ui.vn_text(news_rel['published_at'].max().timestamp() * 1000)}"
            )
        st.caption("Phạm vi dữ liệu thực tế trong kỳ (giờ VN): " + " | ".join(spans))
    elif historical:
        st.info(
            f"Không có dữ liệu giá Live hoặc tin FinBERT trong khoảng {ui.range_label()} (giờ VN)."
        )

    if states["producer"] == "running" and not prod.get("sent"):
        st.info(
            "Producer đang chạy nhưng chưa nhận giao dịch. "
            "Thị trường Mỹ mở khoảng 21:30–04:00 "
            "(mùa đông, giờ Việt Nam)."
        )

    if coll.get("last_error") and states["news"] == "running":
        st.error(f"Lỗi nguồn tin: {coll['last_error']}")

    # Nhật ký kỹ thuật và công cụ kiểm tra tính nhất quán dữ liệu.
    with st.expander("Nhật ký lỗi và đối soát dữ liệu"):
        name = st.selectbox(
            "Nhật ký",
            list(sm.SERVICES),
            format_func=lambda n: sm.SERVICES[n][0],
        )

        st.code(sm.log_tail(name) or "Chưa có nhật ký.")

        if historical:
            st.caption("Công cụ đối soát Flink – Python chạy trên toàn bộ dữ liệu Live đã lưu (không giới hạn theo khoảng Historical).")

        if st.button("Đối soát Flink – Python"):
            from modules.data_pipeline import evaluate_pipeline as ep

            st.markdown(
                ep.render_markdown(
                    ep.compute_report(
                        ep.load_raw(None),
                        ep.load_agg(None),
                    )
                )
            )


ui.live(render)