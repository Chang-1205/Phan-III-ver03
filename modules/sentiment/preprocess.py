"""Tiền xử lý văn bản tin tức (mục 4.3).

Các bước: (1) làm sạch HTML/URL/ký tự lạ, (2) chuẩn hóa Unicode và khoảng trắng,
(3) loại tin trùng, (4) gán tin về từng mã cổ phiếu và đo mức liên quan,
(5) ghép tiêu đề + tóm tắt thành văn bản đưa vào mô hình.
"""
from __future__ import annotations

import html
import re
import unicodedata

from modules.sentiment import config as cfg
from modules.sentiment.sentiment import detect_language

_TAG = re.compile(r"<[^>]+>")
_URL = re.compile(r"https?://\S+|www\.\S+")
_WS = re.compile(r"\s+")
_BOILER = re.compile(r"(read more|click here|sign up for|subscribe to|view comments?|see also)\b.*$", re.I)
_QUOTES = str.maketrans({"\u2018": "'", "\u2019": "'", "\u201c": '"', "\u201d": '"', "\u2013": "-", "\u2014": "-", "\u00a0": " "})
_TOKEN = re.compile(r"[a-z0-9]+")

MAX_TAGS_FOR_TAG_ONLY = 3   # bài gắn quá nhiều mã mà không nhắc tên công ty thường là bản tin tổng hợp


def clean_text(text: str | None) -> str:
    if not text:
        return ""
    t = html.unescape(text)
    t = _TAG.sub(" ", t)
    t = _URL.sub(" ", t)
    t = unicodedata.normalize("NFKC", t).translate(_QUOTES)
    t = _BOILER.sub("", t)
    return _WS.sub(" ", t).strip()


def tokens(text: str) -> set[str]:
    return set(_TOKEN.findall(text.lower()))


def jaccard(a: set[str], b: set[str]) -> float:
    return len(a & b) / len(a | b) if a and b else 0.0


def dedupe(articles: list[dict], threshold: float = 0.85) -> list[dict]:
    """Bỏ tin trùng id, trùng tiêu đề, hoặc gần trùng (độ tương tự Jaccard của tiêu đề >= threshold)."""
    seen_ids: set[str] = set()
    kept: list[dict] = []
    kept_tok: list[set[str]] = []
    for a in sorted(articles, key=lambda x: x["published_at"]):
        if a["id"] in seen_ids:
            continue
        tk = tokens(a["headline"])
        if any(jaccard(tk, other) >= threshold for other in kept_tok):
            continue
        seen_ids.add(a["id"])
        kept.append(a)
        kept_tok.append(tk)
    return kept


def relevance(headline: str, summary: str, symbol: str) -> str:
    """'headline' (tiêu đề nhắc đến công ty) > 'summary' > 'tag' (chỉ được gắn mã)."""
    def hit(text: str) -> bool:
        low = text.lower()
        if re.search(rf"\b{re.escape(symbol.lower())}\b", low):
            return True
        return any(re.search(rf"\b{re.escape(al)}\b", low) for al in cfg.ALIASES.get(symbol, []))
    if hit(headline):
        return "headline"
    if hit(summary):
        return "summary"
    return "tag"


def build_model_text(headline: str, summary: str, max_chars: int = 600) -> str:
    h, s = clean_text(headline), clean_text(summary)
    if s and s.lower().rstrip(".") != h.lower().rstrip(".") and not s.lower().startswith(h.lower()[:40]):
        text = f"{h}. {s}"
    else:
        text = h
    return text[:max_chars]


def preprocess(articles: list[dict], symbols: list[str] | None = None) -> list[dict]:
    """Bài báo thô -> danh sách bản ghi (mỗi cặp bài báo x mã cổ phiếu quan tâm là một bản ghi)."""
    symbols = symbols or cfg.SYMBOLS
    cleaned = []
    for a in articles:
        h = clean_text(a.get("headline"))
        if len(h) < 8:  # tiêu đề rỗng/quá ngắn: bỏ
            continue
        cleaned.append({**a, "headline": h, "summary": clean_text(a.get("summary"))})
    rows = []
    for a in dedupe(cleaned):
        tagged = [s for s in a.get("symbols", []) if s in symbols]
        for sym in tagged:
            rel = relevance(a["headline"], a["summary"], sym)
            if rel == "tag" and len(a.get("symbols", [])) > MAX_TAGS_FOR_TAG_ONLY:
                continue
            model_text = build_model_text(a["headline"], a["summary"])
            rows.append({
                "news_id": a["id"], "symbol": sym, "published_at": a["published_at"],
                "collected_at": a.get("collected_at"),
                "provider": a.get("provider", ""), "source": a.get("source", ""),
                "headline": a["headline"], "summary": a["summary"], "url": a.get("url", ""),
                "relevance": rel, "text": model_text, "language": detect_language(model_text),
            })
    return rows
