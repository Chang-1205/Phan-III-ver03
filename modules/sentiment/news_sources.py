"""Thu thập tin tức tài chính (mục 4.2).

Hai nguồn mở, không mất phí:
  1. Alpaca News API (dữ liệu Benzinga) - cùng khóa API với III.A, lọc theo mã, có dấu thời gian chính xác.
     Một số tài khoản miễn phí bị từ chối (HTTP 403) nên cần phương án dự phòng.
  2. Yahoo Finance RSS - không cần khóa, chỉ trả khoảng vài chục tin mới nhất mỗi mã (nguồn không chính thức).

Mọi bài báo được chuẩn hóa về cùng một dict:
  id, provider, source, published_at (ISO UTC, hậu tố Z), headline, summary, url, symbols (list), author
"""
from __future__ import annotations

import hashlib
import json
import logging
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Iterable

import requests

from modules.sentiment import config as cfg

log = logging.getLogger("news_sources")

ALPACA_NEWS_URL = "https://data.alpaca.markets/v1beta1/news"
YAHOO_RSS_URL = "https://feeds.finance.yahoo.com/rss/2.0/headline"
HEADERS_UA = {"User-Agent": "Mozilla/5.0 (research project; stock-sentiment)"}


class SourceUnavailable(RuntimeError):
    """Nguồn tin từ chối hoặc không truy cập được (thiếu khóa, 403, mất mạng...)."""

    def __init__(self, message: str, status: str | int | None = None):
        super().__init__(message)
        self.status = status


def log_fetch(source: str, ok: bool, n: int = 0, status=None, error: str = "") -> None:
    """Ghi một dòng nhật ký cho mỗi lần gọi nguồn tin: bằng chứng nguồn nào thật sự chạy, lỗi gì, được bao nhiêu tin."""
    entry = {"ts": cfg.iso_z(datetime.now(timezone.utc)), "source": source, "ok": ok, "n": n,
             "status": status, "error": error[:200]}
    try:
        with open(cfg.SOURCE_LOG, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except OSError:  # nhật ký không được làm hỏng luồng chính
        log.warning("Không ghi được %s", cfg.SOURCE_LOG)


RETRYABLE_STATUS = {408, 425, 429, 500, 502, 503, 504}
LAST_FETCH: dict = {"truncated": False, "last_published_at": None}  # trạng thái lượt gọi Alpaca gần nhất


def get_with_retry(url: str, *, retries: int | None = None, backoff: float = 1.0, sleep=time.sleep, **kwargs):
    """GET có retry: lỗi mạng và HTTP 408/425/429/5xx được thử lại với backoff lũy thừa (tôn trọng Retry-After).

    401/403 và các mã 4xx khác KHÔNG retry (khóa sai/gói không cho phép: thử lại không giúp ích).
    Hết số lần thử thì trả về response cuối cùng hoặc ném RequestException cuối cùng cho nơi gọi xử lý.
    """
    retries = cfg.NEWS_HTTP_RETRIES if retries is None else retries
    last_exc: requests.RequestException | None = None
    for attempt in range(retries + 1):
        try:
            r = requests.get(url, **kwargs)
        except requests.RequestException as exc:
            last_exc = exc
            r = None
        if r is not None and r.status_code not in RETRYABLE_STATUS:
            return r
        if attempt == retries:
            break
        delay = backoff * (2 ** attempt)
        if r is not None:
            try:
                delay = max(delay, min(float(r.headers.get("Retry-After", 0)), 60.0))
            except (TypeError, ValueError):
                pass
            log.warning("HTTP %s từ %s; thử lại sau %.1fs (lần %d/%d)", r.status_code, url, delay, attempt + 1, retries)
        else:
            log.warning("Lỗi mạng khi gọi %s: %s; thử lại sau %.1fs (lần %d/%d)", url, last_exc, delay, attempt + 1, retries)
        sleep(delay)
    if r is not None:
        return r
    assert last_exc is not None
    raise last_exc


def _parse_iso(value: str) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


# ------------------------------------------------------------------ Alpaca
def fetch_alpaca(symbols: Iterable[str], start: datetime, end: datetime, limit: int = 50,
                 max_pages: int = 40, timeout: float = 15.0) -> list[dict]:
    if not cfg.ALPACA_API_KEY or not cfg.ALPACA_API_SECRET:
        raise SourceUnavailable("Thiếu ALPACA_API_KEY / ALPACA_API_SECRET trong .env", status="no_key")
    headers = {"APCA-API-KEY-ID": cfg.ALPACA_API_KEY, "APCA-API-SECRET-KEY": cfg.ALPACA_API_SECRET,
               "accept": "application/json"}
    params = {"symbols": ",".join(symbols), "start": cfg.iso_z(start), "end": cfg.iso_z(end),
              "limit": limit, "sort": "asc", "include_content": "false"}
    out: list[dict] = []
    LAST_FETCH.update(truncated=False, last_published_at=None)
    for page in range(max_pages):
        try:
            r = get_with_retry(ALPACA_NEWS_URL, headers=headers, params=params, timeout=timeout)
        except requests.RequestException as exc:
            raise SourceUnavailable(f"Không gọi được Alpaca News: {exc}", status="network") from exc
        if r.status_code in (401, 403):
            raise SourceUnavailable(f"Alpaca News từ chối (HTTP {r.status_code}): {r.text[:120]}", status=r.status_code)
        if r.status_code >= 400:
            raise SourceUnavailable(f"Alpaca News lỗi HTTP {r.status_code}: {r.text[:120]}", status=r.status_code)
        data = r.json()
        fetched_at = cfg.iso_z(datetime.now(timezone.utc))
        for n in data.get("news", []):
            out.append({
                "id": f"alpaca:{n['id']}",
                "provider": "alpaca",
                "source": n.get("source") or "benzinga",
                "published_at": cfg.iso_z(_parse_iso(n["created_at"])),
                "collected_at": fetched_at,
                "headline": n.get("headline", ""),
                "summary": n.get("summary", ""),
                "url": n.get("url", ""),
                "symbols": [s.upper() for s in n.get("symbols", [])],
                "author": n.get("author", ""),
            })
        token = data.get("next_page_token")
        if not token:
            break
        if page == max_pages - 1:
            # Còn trang chưa lấy (sort=asc nên phần còn thiếu là tin MỚI hơn): báo để collector chỉ tiến mốc tới tin cuối đã nhận.
            LAST_FETCH["truncated"] = True
            log.warning("Alpaca News còn trang chưa lấy sau %d trang; lượt sau sẽ lấy tiếp từ tin cuối đã nhận", max_pages)
        params["page_token"] = token
    if out:
        LAST_FETCH["last_published_at"] = out[-1]["published_at"]
    return out


# ------------------------------------------------------------------- Yahoo
def fetch_yahoo(symbols: Iterable[str], timeout: float = 15.0) -> list[dict]:
    out: list[dict] = []
    failures = 0
    symbols = list(symbols)
    for sym in symbols:
        try:
            r = get_with_retry(YAHOO_RSS_URL, params={"s": sym, "region": "US", "lang": "en-US"},
                               headers=HEADERS_UA, timeout=timeout)
            r.raise_for_status()
            root = ET.fromstring(r.content)
        except (requests.RequestException, ET.ParseError) as exc:
            log.warning("Yahoo RSS lỗi với %s: %s", sym, exc)
            failures += 1
            continue
        fetched_at = cfg.iso_z(datetime.now(timezone.utc))
        for item in root.iter("item"):
            link = (item.findtext("link") or "").strip()
            pub = item.findtext("pubDate")
            if not link or not pub:
                continue
            try:
                dt = parsedate_to_datetime(pub)
            except (TypeError, ValueError):
                continue
            dt = dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
            out.append({
                "id": "yahoo:" + hashlib.sha1(link.encode()).hexdigest()[:16],
                "provider": "yahoo",
                "source": "Yahoo Finance",
                "published_at": cfg.iso_z(dt),
                "collected_at": fetched_at,
                "headline": (item.findtext("title") or "").strip(),
                "summary": (item.findtext("description") or "").strip(),
                "url": link,
                "symbols": [sym],
                "author": "",
            })
    if symbols and failures == len(symbols):
        raise SourceUnavailable("Yahoo Finance RSS không truy cập được cho mọi mã", status="network")
    return out


# ------------------------------------------------------------------- chung
def fetch_news(symbols: Iterable[str], start: datetime, end: datetime | None = None,
               source: str | None = None) -> tuple[list[dict], str]:
    """Trả về (danh sách bài báo trong [start, end], tên nguồn thực sự dùng)."""
    source = (source or cfg.NEWS_SOURCE).lower()
    end = end or datetime.now(timezone.utc)
    symbols = list(symbols)
    errors: list[str] = []

    if source in ("auto", "alpaca"):
        try:
            items = fetch_alpaca(symbols, start, end)
            log_fetch("alpaca", True, len(items), status=200)
            return items, "alpaca"
        except SourceUnavailable as exc:
            log_fetch("alpaca", False, 0, exc.status, str(exc))
            errors.append(str(exc))
            log.warning("%s", exc)
            if source == "alpaca":
                raise
    if source in ("auto", "yahoo"):
        try:
            items = fetch_yahoo(symbols)
            lo, hi = cfg.iso_z(start), cfg.iso_z(end)
            kept = [a for a in items if lo <= a["published_at"] <= hi]
            log_fetch("yahoo", True, len(kept), status=200)
            return kept, "yahoo"
        except SourceUnavailable as exc:
            log_fetch("yahoo", False, 0, exc.status, str(exc))
            errors.append(str(exc))
    raise SourceUnavailable("; ".join(errors) or f"Nguồn không hợp lệ: {source}")


def default_start(hours: float) -> datetime:
    return datetime.now(timezone.utc) - timedelta(hours=hours)
