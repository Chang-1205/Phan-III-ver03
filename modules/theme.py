"""Hệ thống giao diện thống nhất cho bảng điều khiển Phân tích dữ liệu tài chính quy mô lớn.

Tách biệt trực quan hai chế độ (Trực tiếp / Lịch sử) và hai phần nội dung (III.A / III.B)
với bảng màu tài chính rõ nét, gọn và dễ hỗ trợ ra quyết định.
"""
from __future__ import annotations

import html
from typing import Iterable

import plotly.graph_objects as go
import streamlit as st

# Bảng màu chuẩn dùng xuyên suốt toàn bộ chương trình
PALETTE = {
    "ink": "#0F172A",
    "muted": "#64748B",
    "border": "#E2E8F0",
    "surface": "#FFFFFF",
    "canvas": "#F4F7FB",
    "primary": "#1D4ED8",
    "primary_soft": "#EFF6FF",
    "iiia": "#1D4ED8",
    "iiia_soft": "#EFF6FF",
    "iiib": "#0F766E",
    "iiib_soft": "#F0FDFA",
    "live": "#059669",
    "live_soft": "#ECFDF5",
    "hist": "#4338CA",
    "hist_soft": "#EEF2FF",
    "pos": "#059669",
    "neu": "#64748B",
    "neg": "#DC2626",
    "warn": "#D97706",
    "warn_soft": "#FFFBEB",
}

SYMBOL_COLORS = [
    "#1D4ED8",
    "#0F766E",
    "#D97706",
    "#7C3AED",
    "#E11D48",
    "#0284C7",
    "#059669",
    "#EA580C",
]


def inject_css(historical: bool = False) -> None:
    """Áp dụng CSS thống nhất cho toàn bộ ứng dụng, phân biệt rõ Trực tiếp và Lịch sử."""
    accent = PALETTE["hist"] if historical else PALETTE["primary"]
    canvas = "#F5F4FB" if historical else "#F4F7FB"

    st.markdown(
        f"""
        <style>
        /* Nền và khung tổng thể gọn, tối ưu không gian hiển thị */
        .stApp {{
            background-color: {canvas};
        }}
        .block-container {{
            padding-top: 1.35rem;
            padding-bottom: 2.5rem;
            max-width: 1420px;
        }}
        /* Thanh bên sắc nét, dễ đọc */
        section[data-testid="stSidebar"] {{
            background-color: #FFFFFF;
            border-right: 1px solid #E2E8F0;
        }}
        section[data-testid="stSidebar"] .block-container {{
            padding-top: 1.2rem;
        }}
        /* Nút chính theo màu chế độ hiện tại */
        .stButton > button[kind="primary"],
        .stFormSubmitButton > button[kind="primary"] {{
            background-color: {accent};
            border-color: {accent};
            border-radius: 8px;
            font-weight: 600;
        }}
        .stButton > button {{
            border-radius: 8px;
            font-weight: 500;
        }}
        /* Thẻ metric chuẩn của Streamlit */
        div[data-testid="stMetric"] {{
            background: #FFFFFF;
            border: 1px solid #E2E8F0;
            border-radius: 12px;
            padding: 0.85rem 1rem;
            box-shadow: 0 1px 2px rgba(15, 23, 42, 0.04);
        }}
        div[data-testid="stMetricLabel"] p {{
            font-size: 0.82rem;
            color: #475569;
            font-weight: 600;
        }}
        div[data-testid="stMetricValue"] {{
            font-size: 1.55rem;
            font-weight: 700;
            color: #0F172A;
        }}
        /* Khung biểu đồ & expander sạch sẽ */
        div[data-testid="stExpander"] {{
            background: #FFFFFF;
            border: 1px solid #E2E8F0;
            border-radius: 12px;
            overflow: hidden;
        }}
        /* Header trang */
        .fbd-hero {{
            display: flex;
            flex-wrap: wrap;
            align-items: center;
            justify-content: space-between;
            gap: 0.75rem 1.25rem;
            background: #FFFFFF;
            border: 1px solid #E2E8F0;
            border-left: 5px solid {accent};
            border-radius: 14px;
            padding: 1.05rem 1.35rem;
            margin-bottom: 1.05rem;
            box-shadow: 0 2px 6px rgba(15, 23, 42, 0.04);
        }}
        .fbd-hero-hist {{
            background: linear-gradient(135deg, #FFFFFF 0%, #EEF2FF 100%);
            border-color: #C7D2FE;
            border-left: 5px solid #4338CA;
        }}
        .fbd-hero-left {{
            min-width: 240px;
            flex: 1;
        }}
        .fbd-pill-row {{
            display: flex;
            flex-wrap: wrap;
            align-items: center;
            gap: 0.45rem;
            margin-bottom: 0.35rem;
        }}
        .fbd-pill {{
            display: inline-flex;
            align-items: center;
            gap: 0.35rem;
            font-size: 0.72rem;
            font-weight: 700;
            letter-spacing: 0.04em;
            text-transform: uppercase;
            padding: 0.22rem 0.62rem;
            border-radius: 999px;
        }}
        .fbd-pill-iiia {{
            background: #EFF6FF;
            color: #1D4ED8;
            border: 1px solid #BFDBFE;
        }}
        .fbd-pill-iiib {{
            background: #F0FDFA;
            color: #0F766E;
            border: 1px solid #99F6E4;
        }}
        .fbd-pill-sys {{
            background: #F1F5F9;
            color: #334155;
            border: 1px solid #CBD5E1;
        }}
        .fbd-pill-live {{
            background: #ECFDF5;
            color: #047857;
            border: 1px solid #A7F3D0;
        }}
        .fbd-pill-hist {{
            background: #EEF2FF;
            color: #3730A3;
            border: 1px solid #C7D2FE;
        }}
        .fbd-dot {{
            width: 7px;
            height: 7px;
            border-radius: 50%;
            background: #10B981;
            box-shadow: 0 0 0 3px rgba(16, 185, 129, 0.22);
            display: inline-block;
        }}
        .fbd-hero-title {{
            margin: 0;
            font-size: 1.55rem;
            font-weight: 800;
            color: #0F172A;
            line-height: 1.25;
        }}
        .fbd-hero-sub {{
            margin: 0.25rem 0 0;
            font-size: 0.9rem;
            color: #475569;
        }}
        .fbd-hero-right {{
            display: flex;
            flex-direction: column;
            align-items: flex-end;
            gap: 0.3rem;
        }}
        .fbd-range-text {{
            font-size: 0.8rem;
            font-weight: 600;
            color: #3730A3;
        }}
        /* Thẻ KPI tùy chỉnh */
        .fbd-kpi-grid {{
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(175px, 1fr));
            gap: 0.75rem;
            margin: 0.65rem 0 0.9rem;
        }}
        .fbd-kpi {{
            background: #FFFFFF;
            border: 1px solid #E2E8F0;
            border-top: 3px solid #CBD5E1;
            border-radius: 12px;
            padding: 0.85rem 1rem;
            box-shadow: 0 1px 2px rgba(15, 23, 42, 0.03);
        }}
        .fbd-kpi-blue {{ border-top-color: #1D4ED8; }}
        .fbd-kpi-teal {{ border-top-color: #0F766E; }}
        .fbd-kpi-pos  {{ border-top-color: #059669; }}
        .fbd-kpi-neg  {{ border-top-color: #DC2626; }}
        .fbd-kpi-hist {{ border-top-color: #4338CA; }}
        .fbd-kpi-warn {{ border-top-color: #D97706; }}
        .fbd-kpi-label {{
            font-size: 0.78rem;
            font-weight: 600;
            color: #64748B;
            margin-bottom: 0.25rem;
        }}
        .fbd-kpi-value {{
            font-size: 1.48rem;
            font-weight: 800;
            color: #0F172A;
            line-height: 1.2;
        }}
        .fbd-kpi-sub {{
            font-size: 0.76rem;
            color: #64748B;
            margin-top: 0.28rem;
        }}
        .fbd-delta-pos {{ color: #059669; font-weight: 700; font-size: 0.8rem; margin-top: 0.2rem; }}
        .fbd-delta-neg {{ color: #DC2626; font-weight: 700; font-size: 0.8rem; margin-top: 0.2rem; }}
        .fbd-delta-neu {{ color: #64748B; font-weight: 600; font-size: 0.8rem; margin-top: 0.2rem; }}
        /* Thẻ mã cổ phiếu nhỏ gọn */
        .fbd-ticker-grid {{
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(165px, 1fr));
            gap: 0.7rem;
            margin: 0.6rem 0 1rem;
        }}
        .fbd-ticker {{
            background: #FFFFFF;
            border: 1px solid #E2E8F0;
            border-radius: 12px;
            padding: 0.8rem 0.95rem;
            box-shadow: 0 1px 2px rgba(15, 23, 42, 0.03);
        }}
        .fbd-ticker-head {{
            display: flex;
            justify-content: space-between;
            align-items: center;
            margin-bottom: 0.25rem;
        }}
        .fbd-ticker-sym {{
            font-size: 0.95rem;
            font-weight: 800;
            color: #0F172A;
        }}
        .fbd-ticker-badge {{
            font-size: 0.72rem;
            font-weight: 700;
            padding: 0.12rem 0.45rem;
            border-radius: 6px;
        }}
        .fbd-badge-pos {{ background: #ECFDF5; color: #047857; }}
        .fbd-badge-neg {{ background: #FEF2F2; color: #B91C1C; }}
        .fbd-badge-neu {{ background: #F1F5F9; color: #475569; }}
        .fbd-ticker-price {{
            font-size: 1.38rem;
            font-weight: 800;
            color: #0F172A;
        }}
        .fbd-ticker-meta {{
            font-size: 0.74rem;
            color: #64748B;
            margin-top: 0.18rem;
        }}
        /* Tiêu đề phân mục */
        .fbd-sec {{
            display: flex;
            align-items: center;
            justify-content: space-between;
            flex-wrap: wrap;
            gap: 0.5rem;
            margin: 1.15rem 0 0.5rem;
            padding-bottom: 0.35rem;
            border-bottom: 1px solid #E2E8F0;
        }}
        .fbd-sec-title {{
            font-size: 1.08rem;
            font-weight: 700;
            color: #0F172A;
        }}
        .fbd-sec-cap {{
            font-size: 0.82rem;
            color: #64748B;
        }}
        /* Sơ đồ kiến trúc 2 luồng III.A và III.B */
        .fbd-arch {{
            background: #FFFFFF;
            border: 1px solid #E2E8F0;
            border-radius: 14px;
            padding: 1rem 1.15rem;
            margin-bottom: 1rem;
            box-shadow: 0 1px 3px rgba(15, 23, 42, 0.03);
        }}
        .fbd-arch-lane {{
            display: flex;
            flex-wrap: wrap;
            align-items: center;
            gap: 0.45rem;
            padding: 0.5rem 0;
        }}
        .fbd-arch-lane + .fbd-arch-lane {{
            border-top: 1px dashed #E2E8F0;
            margin-top: 0.25rem;
            padding-top: 0.75rem;
        }}
        .fbd-arch-tag {{
            min-width: 96px;
            font-size: 0.73rem;
            font-weight: 800;
            text-align: center;
            padding: 0.3rem 0.55rem;
            border-radius: 8px;
        }}
        .fbd-node {{
            background: #F8FAFC;
            border: 1px solid #E2E8F0;
            border-radius: 8px;
            padding: 0.32rem 0.68rem;
            font-size: 0.8rem;
            font-weight: 600;
            color: #1E293B;
        }}
        .fbd-node-a {{ border-color: #BFDBFE; background: #EFF6FF; color: #1E40AF; }}
        .fbd-node-b {{ border-color: #99F6E4; background: #F0FDFA; color: #115E59; }}
        .fbd-node-merge {{ border-color: #C7D2FE; background: #EEF2FF; color: #3730A3; }}
        .fbd-arrow {{
            color: #94A3B8;
            font-weight: 700;
            font-size: 0.85rem;
        }}
        /* Hộp tóm tắt lịch sử (báo cáo) */
        .fbd-summary-box {{
            background: linear-gradient(135deg, #EEF2FF 0%, #FFFFFF 100%);
            border: 1px solid #C7D2FE;
            border-left: 4px solid #4338CA;
            border-radius: 12px;
            padding: 0.9rem 1.15rem;
            margin: 0.65rem 0 1rem;
        }}
        .fbd-summary-title {{
            font-size: 0.9rem;
            font-weight: 800;
            color: #312E81;
            margin-bottom: 0.45rem;
        }}
        .fbd-summary-box ul {{
            margin: 0;
            padding-left: 1.15rem;
            color: #1E293B;
            font-size: 0.87rem;
            line-height: 1.55;
        }}
        /* Trạng thái trống gọn đẹp */
        .fbd-empty {{
            background: #FFFFFF;
            border: 1px dashed #CBD5E1;
            border-radius: 12px;
            padding: 1.4rem 1.2rem;
            text-align: center;
            margin: 0.6rem 0;
        }}
        .fbd-empty-title {{
            font-size: 0.98rem;
            font-weight: 700;
            color: #334155;
        }}
        .fbd-empty-detail {{
            font-size: 0.85rem;
            color: #64748B;
            margin-top: 0.3rem;
        }}
        /* Ghi chú nhỏ trong sidebar */
        .fbd-sb-brand {{
            font-size: 0.78rem;
            font-weight: 800;
            letter-spacing: 0.04em;
            text-transform: uppercase;
            color: #1D4ED8;
            margin-bottom: 0.2rem;
        }}
        .fbd-sb-title {{
            font-size: 0.98rem;
            font-weight: 800;
            color: #0F172A;
            line-height: 1.3;
            margin-bottom: 0.6rem;
        }}
        .fbd-sb-sep {{
            height: 1px;
            background: #E2E8F0;
            margin: 0.7rem 0;
        }}
        /* Giảm nhiễu tiêu đề mặc định của Streamlit */
        div[data-testid="stToolbar"] {{
            opacity: 0.7;
        }}
        </style>
        """,
        unsafe_allow_html=True,
    )


def page_header(
    title: str,
    subtitle: str,
    *,
    part: str | None = None,
    historical: bool = False,
    range_text: str = "",
) -> None:
    """Hiển thị thanh tiêu đề thống nhất phân biệt rõ Phần III.A / III.B và chế độ Trực tiếp / Lịch sử."""
    part_html = ""
    if part == "IIIA":
        part_html = '<span class="fbd-pill fbd-pill-iiia">Phần III.A · Dữ liệu giá</span>'
    elif part == "IIIB":
        part_html = '<span class="fbd-pill fbd-pill-iiib">Phần III.B · Tin tức &amp; cảm xúc</span>'
    elif part == "MERGE":
        part_html = (
            '<span class="fbd-pill fbd-pill-iiib">Phần III.B · Tích hợp</span>'
            '<span class="fbd-pill fbd-pill-iiia">III.A × III.B</span>'
        )
    else:
        part_html = '<span class="fbd-pill fbd-pill-sys">Điều phối hệ thống</span>'

    if historical:
        mode_html = '<span class="fbd-pill fbd-pill-hist">Báo cáo lịch sử</span>'
        range_html = f'<div class="fbd-range-text">{html.escape(range_text)}</div>' if range_text else ""
        cls = "fbd-hero fbd-hero-hist"
    else:
        mode_html = '<span class="fbd-pill fbd-pill-live"><span class="fbd-dot"></span>Trực tiếp</span>'
        range_html = '<div class="fbd-sec-cap">Giờ hiển thị: Việt Nam (UTC+7)</div>'
        cls = "fbd-hero"

    st.markdown(
        f"""
        <div class="{cls}">
            <div class="fbd-hero-left">
                <div class="fbd-pill-row">{part_html}</div>
                <h1 class="fbd-hero-title">{html.escape(title)}</h1>
                <p class="fbd-hero-sub">{html.escape(subtitle)}</p>
            </div>
            <div class="fbd-hero-right">
                {mode_html}
                {range_html}
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def section_heading(title: str, caption: str | None = None) -> None:
    cap_html = f'<span class="fbd-sec-cap">{html.escape(caption)}</span>' if caption else ""
    st.markdown(
        f'<div class="fbd-sec"><span class="fbd-sec-title">{html.escape(title)}</span>{cap_html}</div>',
        unsafe_allow_html=True,
    )


def kpi_row(items: Iterable[dict]) -> None:
    """Hiển thị dãy thẻ KPI gọn đẹp.

    Mỗi item gồm: label, value, sub (tuỳ chọn), delta (tuỳ chọn),
    delta_tone ('pos'|'neg'|'neu'), tone ('blue'|'teal'|'pos'|'neg'|'hist'|'warn'|'default').
    """
    cards: list[str] = []
    for item in items:
        tone = item.get("tone", "default")
        tone_cls = f"fbd-kpi fbd-kpi-{tone}" if tone != "default" else "fbd-kpi"
        delta = item.get("delta")
        delta_tone = item.get("delta_tone", "neu")
        delta_html = (
            f'<div class="fbd-delta-{delta_tone}">{html.escape(str(delta))}</div>'
            if delta
            else ""
        )
        sub = item.get("sub")
        sub_html = f'<div class="fbd-kpi-sub">{html.escape(str(sub))}</div>' if sub else ""
        cards.append(
            f'<div class="{tone_cls}">'
            f'<div class="fbd-kpi-label">{html.escape(str(item["label"]))}</div>'
            f'<div class="fbd-kpi-value">{html.escape(str(item["value"]))}</div>'
            f'{delta_html}{sub_html}</div>'
        )
    st.markdown(f'<div class="fbd-kpi-grid">{"".join(cards)}</div>', unsafe_allow_html=True)


def ticker_cards(items: Iterable[dict]) -> None:
    """Hiển thị dãy thẻ giá từng mã cổ phiếu theo dạng bảng điện tài chính."""
    cards: list[str] = []
    for item in items:
        badge_text = item.get("badge")
        badge_tone = item.get("badge_tone", "neu")
        badge_html = (
            f'<span class="fbd-ticker-badge fbd-badge-{badge_tone}">{html.escape(badge_text)}</span>'
            if badge_text
            else ""
        )
        meta = item.get("meta")
        meta_html = f'<div class="fbd-ticker-meta">{html.escape(meta)}</div>' if meta else ""
        cards.append(
            f'<div class="fbd-ticker">'
            f'<div class="fbd-ticker-head">'
            f'<span class="fbd-ticker-sym">{html.escape(item["symbol"])}</span>{badge_html}'
            f'</div>'
            f'<div class="fbd-ticker-price">{html.escape(item["price"])}</div>'
            f'{meta_html}</div>'
        )
    st.markdown(f'<div class="fbd-ticker-grid">{"".join(cards)}</div>', unsafe_allow_html=True)


def architecture_flow() -> None:
    """Sơ đồ luồng tuần tự hai phần III.A và III.B của hệ thống."""
    st.markdown(
        """
        <div class="fbd-arch">
            <div class="fbd-arch-lane">
                <span class="fbd-arch-tag fbd-pill-iiia">PHẦN III.A</span>
                <span class="fbd-node fbd-node-a">Alpaca IEX</span>
                <span class="fbd-arrow">→</span>
                <span class="fbd-node fbd-node-a">Thu thập giá</span>
                <span class="fbd-arrow">→</span>
                <span class="fbd-node fbd-node-a">Redpanda (stock.raw)</span>
                <span class="fbd-arrow">→</span>
                <span class="fbd-node fbd-node-a">Apache Flink (1 phút)</span>
                <span class="fbd-arrow">→</span>
                <span class="fbd-node fbd-node-a">Lưu trữ (SQLite)</span>
                <span class="fbd-arrow">→</span>
                <span class="fbd-node fbd-node-merge">Trang III.A · Giá</span>
            </div>
            <div class="fbd-arch-lane">
                <span class="fbd-arch-tag fbd-pill-iiib">PHẦN III.B</span>
                <span class="fbd-node fbd-node-b">Alpaca / Yahoo RSS</span>
                <span class="fbd-arrow">→</span>
                <span class="fbd-node fbd-node-b">Thu thập tin</span>
                <span class="fbd-arrow">→</span>
                <span class="fbd-node fbd-node-b">Redpanda (news.raw)</span>
                <span class="fbd-arrow">→</span>
                <span class="fbd-node fbd-node-b">FinBERT (tiếng Anh)</span>
                <span class="fbd-arrow">→</span>
                <span class="fbd-node fbd-node-b">Lưu trữ (SQLite)</span>
                <span class="fbd-arrow">→</span>
                <span class="fbd-node fbd-node-merge">Cảm xúc &amp; Tích hợp</span>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def summary_box(title: str, bullets: Iterable[str]) -> None:
    """Hộp tóm tắt số liệu thực tế dành cho chế độ Lịch sử."""
    items = "".join(f"<li>{html.escape(b)}</li>" for b in bullets if b)
    if not items:
        return
    st.markdown(
        f'<div class="fbd-summary-box">'
        f'<div class="fbd-summary-title">{html.escape(title)}</div>'
        f'<ul>{items}</ul></div>',
        unsafe_allow_html=True,
    )


def empty_state(title: str, detail: str) -> None:
    st.markdown(
        f'<div class="fbd-empty">'
        f'<div class="fbd-empty-title">{html.escape(title)}</div>'
        f'<div class="fbd-empty-detail">{html.escape(detail)}</div></div>',
        unsafe_allow_html=True,
    )


def style_plotly(
    fig: go.Figure,
    *,
    height: int = 380,
    xaxis_title: str | None = None,
    yaxis_title: str | None = None,
    legend_top: bool = True,
    hovermode: str | None = None,
) -> go.Figure:
    """Chuẩn hóa kiểu hiển thị biểu đồ Plotly cho giao diện tài chính sáng, gọn."""
    layout_kwargs: dict = dict(
        height=height,
        template="plotly_white",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="#FFFFFF",
        font=dict(family="Inter, system-ui, sans-serif", color="#1E293B", size=12),
        margin=dict(l=14, r=14, t=42 if legend_top else 24, b=18),
    )
    if legend_top:
        layout_kwargs["legend"] = dict(
            orientation="h",
            yanchor="bottom",
            y=1.02,
            xanchor="left",
            x=0,
            title_text="",
        )
    if xaxis_title is not None:
        layout_kwargs["xaxis_title"] = xaxis_title
    if yaxis_title is not None:
        layout_kwargs["yaxis_title"] = yaxis_title
    if hovermode is not None:
        layout_kwargs["hovermode"] = hovermode
    fig.update_layout(**layout_kwargs)
    fig.update_xaxes(showgrid=True, gridcolor="#F1F5F9", zeroline=False, linecolor="#CBD5E1")
    fig.update_yaxes(showgrid=True, gridcolor="#F1F5F9", zeroline=False, linecolor="#CBD5E1")
    return fig
