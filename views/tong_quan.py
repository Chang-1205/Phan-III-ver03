import importlib.util
import sys

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from modules import company, service_manager as sm, theme, ui
from modules.data_pipeline import config as acfg
from modules.sentiment import config as ncfg

historical = ui.is_historical()
current = ui.symbols()

theme.page_header(
    "Tổng quan hệ thống",
    "Cấu hình danh sách mã cổ phiếu, điều phối dịch vụ và theo dõi hai luồng dữ liệu III.A & III.B.",
    part=None,
    historical=historical,
    range_text=ui.range_label(),
)

# Sơ đồ luồng tuần tự tách rõ Phần III.A và Phần III.B
theme.architecture_flow()

if msg := st.session_state.pop("notice", None):
    st.success(msg)


def _save_symbol_list(symbol_tokens: list[str]) -> None:
    with st.spinner("Đang xác minh mã cổ phiếu với Alpaca..."):
        saved = company.apply_symbols(symbol_tokens)
        # Khởi động lại cả bộ thu thập giá để không giữ danh sách mã cũ trên WebSocket.
        restart = [
            n for n in ("finbert", "news", "producer")
            if sm.state(n) != "stopped"
        ]
        if restart:
            sm.stop(restart)
            sm.start(restart)
    st.session_state["notice"] = f"Đã lưu {len(saved)} mã theo dõi: " + ", ".join(saved)
    st.rerun()


def _activity_by_hour_chart(prices: pd.DataFrame, news_rel: pd.DataFrame) -> go.Figure:
    """Biểu đồ phân bổ hoạt động giá và tin tức theo giờ trong ngày (giờ VN)."""
    hours = list(range(24))
    p_counts = [0] * 24
    n_counts = [0] * 24

    if len(prices):
        ph = prices["timestamp"].dt.tz_convert(ui.TZ).dt.hour.value_counts()
        for h, cnt in ph.items():
            p_counts[int(h)] = int(cnt)
    if len(news_rel):
        nh = news_rel["published_at"].dt.tz_convert(ui.TZ).dt.hour.value_counts()
        for h, cnt in nh.items():
            n_counts[int(h)] = int(cnt)

    fig = go.Figure()
    fig.add_trace(
        go.Bar(
            x=[f"{h:02d}h" for h in hours],
            y=p_counts,
            name="Cửa sổ giá 1 phút (III.A)",
            marker_color=theme.PALETTE["iiia"],
            opacity=0.88,
        )
    )
    fig.add_trace(
        go.Bar(
            x=[f"{h:02d}h" for h in hours],
            y=n_counts,
            name="Tin liên quan (III.B)",
            marker_color=theme.PALETTE["iiib"],
            opacity=0.88,
        )
    )
    fig.update_layout(barmode="group")
    return theme.style_plotly(
        fig,
        height=310,
        xaxis_title="Giờ trong ngày (giờ Việt Nam)",
        yaxis_title="Số bản ghi",
    )


def _historical_bullets(prices: pd.DataFrame, news_rel: pd.DataFrame) -> list[str]:
    bullets: list[str] = []
    if len(prices):
        n_sym = int(prices["symbol"].nunique())
        total_vol = int(prices["volume"].fillna(0).sum()) if "volume" in prices else 0
        total_trades = int(prices["trade_count"].fillna(0).sum()) if "trade_count" in prices else 0
        span_p = (
            f"{ui.vn_short(prices['timestamp'].min().timestamp() * 1000)} → "
            f"{ui.vn_short(prices['timestamp'].max().timestamp() * 1000)}"
        )
        bullets.append(
            f"Luồng giá (III.A): ghi nhận {len(prices):,} cửa sổ 1 phút cho {n_sym} mã "
            f"({total_trades:,} giao dịch, khối lượng {total_vol:,}), phạm vi {span_p} (giờ VN)."
        )
        # Biến động mạnh nhất / yếu nhất trong kỳ (chỉ từ số liệu thật)
        changes = []
        for sym, g in prices.groupby("symbol"):
            g = g.sort_values("timestamp")
            col = "close" if "close" in g and g["close"].notna().any() else "price"
            s = g[col].dropna()
            if len(s) >= 2 and s.iloc[0] > 0:
                changes.append((sym, (s.iloc[-1] / s.iloc[0] - 1) * 100))
        if changes:
            changes.sort(key=lambda x: x[1], reverse=True)
            best_sym, best_pct = changes[0]
            worst_sym, worst_pct = changes[-1]
            if len(changes) > 1:
                bullets.append(
                    f"Biến động giá trong kỳ: tăng cao nhất {best_sym} ({best_pct:+.2f}%), "
                    f"thấp nhất {worst_sym} ({worst_pct:+.2f}%)."
                )
            else:
                bullets.append(f"Biến động giá của {best_sym} trong kỳ: {best_pct:+.2f}%.")
        peak_h = int(prices["timestamp"].dt.tz_convert(ui.TZ).dt.hour.value_counts().idxmax())
        bullets.append(
            f"Khung giờ có mật độ giao dịch dày nhất: {peak_h:02d}:00 – {peak_h:02d}:59 (giờ VN)."
        )
    else:
        bullets.append("Luồng giá (III.A): chưa có dữ liệu giá trực tiếp trong khoảng thời gian đã chọn.")

    if len(news_rel):
        n_unique = int(news_rel["news_id"].nunique()) if "news_id" in news_rel else len(news_rel)
        pos = int((news_rel["label"] == "positive").sum())
        neu = int((news_rel["label"] == "neutral").sum())
        neg = int((news_rel["label"] == "negative").sum())
        avg_s = float(news_rel["score"].mean())
        bullets.append(
            f"Tin tức (III.B): {n_unique:,} bài tin liên quan ({len(news_rel):,} bản ghi tin × mã) — "
            f"Tích cực: {pos}, Trung tính: {neu}, Tiêu cực: {neg} (điểm trung bình {avg_s:+.3f})."
        )
    else:
        bullets.append("Tin tức (III.B): chưa có tin tức FinBERT liên quan trong khoảng thời gian đã chọn.")

    return bullets


# ------------------------------------------------------------------
# Chế độ Trực tiếp: bảng cấu hình mã và điều khiển dịch vụ ở trên cùng
# ------------------------------------------------------------------
if not historical:
    theme.section_heading("Cấu hình và điều khiển hệ thống")

    cfg_col, ctl_col = st.columns([1.45, 1.0], gap="medium")

    with cfg_col:
        with st.form("symbols"):
            st.markdown("**Danh sách mã cổ phiếu theo dõi (sàn Mỹ)**")
            typed = st.text_area(
                "Nhập từ 1 đến 30 mã, cách nhau bằng dấu phẩy hoặc khoảng trắng",
                ", ".join(current),
                placeholder="Ví dụ: AAPL, MSFT, NVDA, TSLA, AMZN",
                height=78,
                key="symbols_" + ",".join(current),
            )
            submit_cfg = st.form_submit_button("Lưu danh sách mã", type="primary")
            if submit_cfg:
                try:
                    _save_symbol_list(typed.replace(",", " ").replace(";", " ").split())
                except Exception as exc:
                    st.error(str(exc))

        st.caption(
            "Gợi ý bộ mã thanh khoản cao & tần suất tin tức đều "
            "(tránh mã tiêu dùng phòng thủ ít tin như KO):"
        )
        p1, p2, p3 = st.columns(3)
        if p1.button("Khuyến nghị: AAPL, MSFT, NVDA, TSLA, AMZN", width="stretch"):
            try:
                _save_symbol_list(ui.RECOMMENDED_SYMBOLS)
            except Exception as exc:
                st.error(str(exc))
        if p2.button("Có META (thay AAPL)", width="stretch"):
            try:
                _save_symbol_list(ui.ALT_SYMBOLS_WITH_META)
            except Exception as exc:
                st.error(str(exc))
        if p3.button("Có GOOGL (thay AAPL)", width="stretch"):
            try:
                _save_symbol_list(ui.ALT_SYMBOLS_WITH_GOOGL)
            except Exception as exc:
                st.error(str(exc))

    with ctl_col:
        st.markdown("**Điều khiển dịch vụ nền**")
        if not sm.has_keys():
            st.warning(
                "Chưa có khóa kết nối Alpaca. Mở file `.env`, điền "
                "`ALPACA_API_KEY` và `ALPACA_API_SECRET` rồi lưu lại."
            )
        else:
            st.success("Đã cấu hình khóa kết nối Alpaca.")

        b1, b2 = st.columns(2)
        if b1.button("▶ Khởi động hệ thống", type="primary", width="stretch"):
            try:
                with st.spinner(
                    "Đang khởi động Redpanda, Flink và các dịch vụ "
                    "(lần đầu có thể mất vài phút)..."
                ):
                    sm.start()
                st.success("Đã gửi lệnh khởi động. Trạng thái sẽ cập nhật bên dưới.")
            except Exception as exc:
                st.error(f"Không khởi động được: {exc}")

        if b2.button("■ Dừng dịch vụ", width="stretch"):
            sm.stop()
            st.info("Đã gửi lệnh dừng các dịch vụ.")

        if (
            importlib.util.find_spec("transformers") is None
            or importlib.util.find_spec("torch") is None
        ):
            st.warning("Chưa cài thư viện mô hình FinBERT.")
            if st.button("Cài thư viện FinBERT", width="stretch"):
                try:
                    with st.spinner("Đang cài đặt torch và transformers..."):
                        sm.run(
                            [sys.executable, "-m", "pip", "install", "-r", "requirements-finbert.txt"],
                            1800,
                        )
                    st.success("Đã cài xong thư viện FinBERT.")
                except Exception as exc:
                    st.error(str(exc))

        st.caption(
            "Khi đổi danh sách mã, hệ thống tự động khởi động lại các dịch vụ "
            "đang chạy để tránh trộn hoặc loại bỏ nhầm dữ liệu mã cũ."
        )


def render():
    prod, cons = (
        acfg.read_status(p)
        for p in (acfg.PRODUCER_STATUS, acfg.CONSUMER_STATUS)
    )
    coll, _ = (
        ncfg.read_status(p)
        for p in (ncfg.COLLECTOR_STATUS, ncfg.FINBERT_STATUS)
    )

    all_prices = ui.load_prices(use_mode=False)
    all_news_rel, all_news_tag = ui.load_news(use_mode=False)

    if historical:
        prices = ui.apply_historical_filters(all_prices, "timestamp")
        news_rel = ui.apply_historical_filters(all_news_rel, "published_at")
        news_tag = ui.apply_historical_filters(all_news_tag, "published_at")
    else:
        prices = all_prices
        news_rel, news_tag = all_news_rel, all_news_tag

    states = {n: sm.state(n) for n in sm.SERVICES}
    badge = {
        "running": "🟢 Đang chạy",
        "starting": "🟡 Đang khởi động",
        "stopped": "⚪ Đã dừng",
    }
    service_labels_vi = {
        "flink": "Apache Flink (cửa sổ 1 phút)",
        "consumer": "Bộ lưu giá (Consumer → SQLite)",
        "finbert": "FinBERT (phân tích cảm xúc)",
        "news": "Thu thập tin tức (Alpaca / RSS)",
        "producer": "Thu thập giá (Alpaca IEX)",
    }
    service_part = {
        "flink": "Phần III.A",
        "consumer": "Phần III.A",
        "producer": "Phần III.A",
        "news": "Phần III.B",
        "finbert": "Phần III.B",
    }
    data_desc = {
        "flink": f"{len(all_prices):,} cửa sổ giá trực tiếp đã lưu",
        "consumer": f"Ghi gần nhất: {ui.vn_short(cons.get('last_written_ms'))}",
        "finbert": f"{len(all_news_rel) + len(all_news_tag):,} kết quả đã lưu",
        "news": f"{coll.get('sent', 0):,} tin ở lượt chạy gần nhất",
        "producer": f"{prod.get('sent', 0):,} giao dịch ở lượt chạy gần nhất",
    }

    if historical:
        theme.section_heading(
            "Tổng kết báo cáo lịch sử",
            f"Phạm vi lọc: {ui.range_label()} · Chỉ tính dữ liệu thực (loại bản phát lại & bản thử nghiệm)",
        )
        theme.kpi_row(
            [
                {
                    "label": "Cửa sổ giá 1 phút (III.A)",
                    "value": f"{len(prices):,}",
                    "sub": f"{int(prices['symbol'].nunique()) if len(prices) else 0} / {len(current)} mã có dữ liệu",
                    "tone": "hist",
                },
                {
                    "label": "Tổng giao dịch (III.A)",
                    "value": (
                        f"{int(prices['trade_count'].fillna(0).sum()):,}"
                        if len(prices) and "trade_count" in prices
                        else "0"
                    ),
                    "sub": (
                        f"Khối lượng: {int(prices['volume'].fillna(0).sum()):,}"
                        if len(prices) and "volume" in prices
                        else "Chưa có"
                    ),
                    "tone": "blue",
                },
                {
                    "label": "Bài tin liên quan (III.B)",
                    "value": f"{news_rel['news_id'].nunique() if len(news_rel) else 0:,}",
                    "sub": f"{len(news_rel):,} bản ghi tin × mã",
                    "tone": "teal",
                },
                {
                    "label": "Điểm cảm xúc trung bình",
                    "value": f"{news_rel['score'].mean():+.3f}" if len(news_rel) else "—",
                    "sub": f"Ngoài phạm vi (chỉ gắn mã): {news_tag['news_id'].nunique() if len(news_tag) else 0:,}",
                    "tone": (
                        "pos" if len(news_rel) and news_rel["score"].mean() > 0.05
                        else "neg" if len(news_rel) and news_rel["score"].mean() < -0.05
                        else "default"
                    ),
                },
            ]
        )

        theme.summary_box("Nhận xét tổng quát từ dữ liệu thực tế", _historical_bullets(prices, news_rel))

        if len(prices) or len(news_rel):
            theme.section_heading(
                "Phân bổ hoạt động theo khung giờ trong ngày (giờ VN)",
                "Phiên giao dịch chính của sàn Mỹ thường rơi vào 21:30–04:00 (mùa đông, giờ Việt Nam)",
            )
            st.plotly_chart(_activity_by_hour_chart(prices, news_rel), width="stretch")

            # Bảng phạm vi dữ liệu từng mã
            sym_rows = []
            for sym in current:
                sp = prices[prices["symbol"] == sym] if len(prices) else prices
                sn = news_rel[news_rel["symbol"] == sym] if len(news_rel) else news_rel
                sym_rows.append(
                    {
                        "Mã": sym,
                        "Cửa sổ giá (III.A)": len(sp),
                        "Giá mới nhất kỳ": (
                            f"${sp['close'].fillna(sp['price']).iloc[-1]:,.2f}"
                            if len(sp) and "close" in sp
                            else (f"${sp['price'].iloc[-1]:,.2f}" if len(sp) else "Chưa có")
                        ),
                        "Số tin liên quan (III.B)": len(sn),
                        "Cảm xúc TB": sn["score"].mean() if len(sn) else None,
                    }
                )
            theme.section_heading("Độ bao phủ dữ liệu theo mã cổ phiếu")
            st.dataframe(
                pd.DataFrame(sym_rows),
                hide_index=True,
                width="stretch",
                column_config={"Cảm xúc TB": st.column_config.NumberColumn(format="%+.3f")},
            )
        else:
            theme.empty_state(
                "Không có dữ liệu trong khoảng thời gian đã chọn",
                f"Phạm vi lọc hiện tại: {ui.range_label()}. Hãy thử mở rộng ngày/giờ ở thanh bên hoặc kiểm tra dữ liệu đã lưu.",
            )

        with st.expander("Trạng thái dịch vụ trực tiếp hiện tại (tách biệt với báo cáo lịch sử)"):
            rows = [
                {
                    "Phân hệ": "Dùng chung",
                    "Thành phần": "Redpanda (truyền thông điệp)",
                    "Trạng thái": badge["running" if sm.broker_up() else "stopped"],
                    "Ghi chú": "Trung gian truyền luồng giá & tin tức",
                }
            ]
            rows += [
                {
                    "Phân hệ": service_part[n],
                    "Thành phần": service_labels_vi[n],
                    "Trạng thái": badge[states[n]],
                    "Ghi chú": data_desc[n],
                }
                for n in sm.SERVICES
            ]
            st.dataframe(rows, hide_index=True, width="stretch")

    else:
        theme.section_heading(
            "Chỉ số dữ liệu trực tiếp đang lưu",
            f"Theo dõi {len(current)} mã: {', '.join(current)}",
        )
        theme.kpi_row(
            [
                {
                    "label": "Cửa sổ giá 1 phút (III.A)",
                    "value": f"{len(prices):,}",
                    "sub": f"{int(prices['symbol'].nunique()) if len(prices) else 0} / {len(current)} mã có giá",
                    "tone": "blue",
                },
                {
                    "label": "Giá mới nhất (giờ VN)",
                    "value": (
                        ui.vn_short(prices["timestamp"].max().timestamp() * 1000)
                        if len(prices)
                        else "Chưa có"
                    ),
                    "sub": "Nguồn: Alpaca IEX → Flink",
                    "tone": "blue",
                },
                {
                    "label": "Bài tin đã phân tích (III.B)",
                    "value": f"{news_rel['news_id'].nunique() if len(news_rel) else 0:,}",
                    "sub": f"Ngoài ra có {news_tag['news_id'].nunique() if len(news_tag) else 0:,} tin chỉ gắn mã",
                    "tone": "teal",
                },
                {
                    "label": "Tin mới nhất (giờ VN)",
                    "value": (
                        ui.vn_short(news_rel["published_at"].max().timestamp() * 1000)
                        if len(news_rel)
                        else "Chưa có"
                    ),
                    "sub": "Mô hình: FinBERT (tiếng Anh)",
                    "tone": "teal",
                },
            ]
        )

        theme.section_heading("Trạng thái các dịch vụ nền")
        rows = [
            {
                "Phân hệ": "Dùng chung",
                "Thành phần": "Redpanda (truyền thông điệp)",
                "Trạng thái": badge["running" if sm.broker_up() else "stopped"],
                "Dữ liệu thực nhận": "Trung gian truyền luồng giá & tin tức",
            }
        ]
        rows += [
            {
                "Phân hệ": service_part[n],
                "Thành phần": service_labels_vi[n],
                "Trạng thái": badge[states[n]],
                "Dữ liệu thực nhận": data_desc[n],
            }
            for n in sm.SERVICES
        ]
        st.dataframe(rows, hide_index=True, width="stretch")

        if states["producer"] == "running" and not prod.get("sent"):
            st.info(
                "Dịch vụ thu thập giá đang chạy nhưng chưa nhận giao dịch mới. "
                "Thị trường Mỹ mở cửa khoảng 21:30–04:00 (mùa đông, giờ Việt Nam)."
            )

        if coll.get("last_error") and states["news"] == "running":
            st.error(f"Lỗi nguồn tin tức: {coll['last_error']}")

    # Nhật ký vận hành thu gọn (đã loại bỏ nút đối soát nặng & gây rối khỏi giao diện chính)
    with st.expander("Nhật ký vận hành (nâng cao)"):
        name = st.selectbox(
            "Chọn dịch vụ xem nhật ký",
            list(sm.SERVICES),
            format_func=lambda n: service_labels_vi[n],
        )
        st.code(sm.log_tail(name) or "Chưa có nhật ký.")
        st.caption(
            "Kiểm chứng đối soát Flink – Python cho báo cáo học thuật được thực hiện qua dòng lệnh: "
            "`python -m modules.data_pipeline.evaluate_pipeline`."
        )


ui.live(render)