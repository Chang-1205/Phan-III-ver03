"""Thu thập tin (Producer của III.B): gọi nguồn tin định kỳ và đẩy bài mới vào topic news.raw.

Khóa message = id bài báo; giá trị = JSON bài báo đã chuẩn hóa (xem news_sources.py).
Chạy: python -m modules.sentiment.news_collector [--lookback-hours 24] [--interval 60] [--once] [--dry-run]

Độ tin cậy (P0):
  - Delivery callback: một cặp (bài, mã) chỉ được đánh dấu "đã gửi" (seen) khi Redpanda xác nhận đã nhận.
    Gửi thất bại thì giữ trong hàng đợi gửi lại (tối đa NEWS_MAX_SEND_ATTEMPTS lần, sau đó vào dead-letter).
  - Retry nguồn tin: news_sources.get_with_retry (backoff lũy thừa cho 429/5xx/lỗi mạng).
  - Truy vấn chồng lấn: mỗi lượt lấy từ (mốc thành công gần nhất - NEWS_OVERLAP_SECONDS); trùng lặp bị khử
    bằng (news_id, symbol). Mốc chỉ tiến khi lượt gọi nguồn thành công VÀ mọi tin mới đã được xác nhận gửi.
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from datetime import datetime, timedelta, timezone

from modules.logging_utils import log_error, log_warning, setup_logging
from modules.sentiment import config as cfg
from modules.sentiment import news_sources, storage
from modules.sentiment.sentiment_worker import produce_with_backpressure
from modules.sentiment.news_sources import SourceUnavailable, default_start, fetch_news
from modules.symbols import assert_experiment_symbols

log = logging.getLogger("news_collector")


def unseen_symbol_links(article: dict, symbols: set[str], seen: set[tuple[str, str]]) -> set[tuple[str, str]]:
    news_id = str(article["id"])
    return {
        (news_id, symbol)
        for symbol in article.get("symbols", [])
        if symbol in symbols and (news_id, symbol) not in seen
    }


def next_query_start(last_success_end: datetime, initial_start: datetime, overlap_seconds: int) -> datetime:
    """Mốc bắt đầu của lượt truy vấn kế tiếp: lùi `overlap_seconds` so với mốc thành công gần nhất."""
    return max(initial_start, last_success_end - timedelta(seconds=overlap_seconds))


class DeliveryTracker:
    """Theo dõi xác nhận gửi (delivery callback) của từng bài; chỉ bài được xác nhận mới vào `seen`."""

    def __init__(self, seen: set[tuple[str, str]], max_attempts: int = cfg.NEWS_MAX_SEND_ATTEMPTS):
        self.seen = seen
        self.max_attempts = max_attempts
        self.confirmed = 0
        self.failed_events = 0
        self.dropped = 0
        self.pending: dict[str, tuple[dict, set[tuple[str, str]]]] = {}   # id -> (bài, liên kết)
        self.retry: dict[str, tuple[dict, set[tuple[str, str]], int]] = {}  # id -> (bài, liên kết, số lần đã gửi)
        self._attempts: dict[str, int] = {}

    def register(self, article: dict, links: set[tuple[str, str]]) -> None:
        news_id = str(article["id"])
        self._attempts[news_id] = self._attempts.get(news_id, 0) + 1
        self.pending[news_id] = (article, links)

    def callback_for(self, news_id: str):
        def on_delivery(err, msg) -> None:
            item = self.pending.pop(news_id, None)
            if item is None:
                return
            article, links = item
            if err is None:
                self.seen.update(links)
                self.confirmed += 1
                self.retry.pop(news_id, None)
                self._attempts.pop(news_id, None)
                return
            self.failed_events += 1
            attempts = self._attempts.get(news_id, 1)
            if attempts >= self.max_attempts:
                self.dropped += 1
                self.retry.pop(news_id, None)
                self._attempts.pop(news_id, None)
                log_error(log, "E-B103", "Bài %s bị loại sau %d lần gửi lỗi: %s", news_id, attempts, err)
                _dead_letter(article, str(err))
            else:
                log_warning(log, "E-B102", "Gửi bài %s thất bại (lần %d/%d): %s; sẽ gửi lại",
                            news_id, attempts, self.max_attempts, err)
                self.retry[news_id] = (article, links, attempts)
        return on_delivery

    @property
    def all_settled(self) -> bool:
        return not self.pending and not self.retry


def _dead_letter(article: dict, reason: str) -> None:
    try:
        with open(cfg.DEAD_LETTER, "a", encoding="utf-8") as f:
            f.write(json.dumps({"ts_ms": cfg.utc_now_ms(), "kind": "collector_send_failed", "reason": reason[:300],
                                "payload": article}, ensure_ascii=False) + "\n")
    except OSError:
        log.warning("Không ghi được dead-letter %s", cfg.DEAD_LETTER)


def send_articles(producer, tracker: DeliveryTracker, items: list[tuple[dict, set[tuple[str, str]]]],
                  topic: str = cfg.TOPIC_NEWS_RAW, flush_timeout: float = 15.0) -> int:
    """Gửi các bài lên Redpanda và chờ delivery callback. Trả về số bài còn chưa được xác nhận."""
    for article, links in items:
        news_id = str(article["id"])
        tracker.register(article, links)
        err = produce_with_backpressure(producer, topic, news_id.encode(),
                                        json.dumps(article, ensure_ascii=False).encode(), tracker.callback_for(news_id))
        if err:  # lỗi tức thời: coi như gửi thất bại để đưa vào hàng đợi gửi lại
            tracker.callback_for(news_id)(RuntimeError(err), None)
        producer.poll(0)
    undelivered = producer.flush(flush_timeout)
    if undelivered:
        # callback chưa kịp chạy: coi như thất bại để gửi lại; seen không bị đánh dấu
        for news_id in list(tracker.pending):
            tracker.callback_for(news_id)(RuntimeError("flush timeout"), None)
    return len(tracker.pending) + len(tracker.retry)


class CollectorState:
    """Trạng thái giữa các lượt thu thập (tách khỏi vòng lặp để kiểm thử được kịch bản nguồn tin lỗi kéo dài)."""

    def __init__(self, initial_start: datetime, seen: set[tuple[str, str]] | None = None):
        self.seen: set[tuple[str, str]] = seen if seen is not None else set()
        self.tracker = DeliveryTracker(self.seen)
        self.initial_start = initial_start
        self.last_success_end = initial_start
        self.start = initial_start
        self.sent = 0
        self.errors = 0
        self.consecutive_failures = 0
        self.by_provider: dict[str, int] = {}
        self.last_error = ""
        self.provider = "-"


def next_sleep(interval: int, consecutive_failures: int, cap_multiplier: int = 8) -> float:
    """Nguồn lỗi liên tiếp thì giãn khoảng chờ (x2 mỗi lần, tối đa x8) để không dồn dập gọi nguồn đang hỏng."""
    return interval * min(2 ** max(consecutive_failures, 0) if consecutive_failures else 1, cap_multiplier)


def run_cycle(state: CollectorState, symbols: list[str], source: str, overlap_seconds: int, producer,
              fetch=fetch_news, now: datetime | None = None, print_fn=print) -> bool:
    """Một lượt thu thập. Trả về True nếu lượt hoàn tất (nguồn trả đủ VÀ mọi tin mới đã được xác nhận gửi).

    Khi nguồn lỗi (sau khi đã retry trong news_sources) hoặc còn tin chưa được xác nhận, `last_success_end` KHÔNG tiến:
    lượt kế tiếp truy vấn lại từ cùng mốc (cộng chồng lấn) nên khoảng thời gian bị lỡ được lấy bù khi nguồn hồi phục.
    """
    end = now or datetime.now(timezone.utc)
    state.start = next_query_start(state.last_success_end, state.initial_start, overlap_seconds)
    tracker = state.tracker
    try:
        articles, state.provider = fetch(symbols, state.start, end, source)
    except SourceUnavailable as exc:
        state.errors += 1
        state.consecutive_failures += 1
        state.last_error = str(exc)[:200]
        log_error(log, "E-B101", "Nguồn tin lỗi (đã retry, lần liên tiếp thứ %d): %s", state.consecutive_failures, exc)
        return False
    state.consecutive_failures = 0
    batch = []
    pending = state.seen.copy()
    selected = set(symbols)
    for article in articles:
        links = unseen_symbol_links(article, selected, pending)
        if links:
            batch.append((article, links))
            pending.update(links)
    # bài đang chờ gửi lại ở lượt trước được gộp vào lượt này
    retry_items = [(a, l) for a, l, _ in tracker.retry.values()]
    tracker.retry.clear()
    retry_ids = {str(a["id"]) for a, _ in retry_items}
    to_send = retry_items + [item for item in batch if str(item[0]["id"]) not in retry_ids]
    if producer is None:
        for article, links in to_send:
            print_fn(json.dumps(article, ensure_ascii=False))
            state.seen.update(links)
            state.sent += 1
            state.by_provider[state.provider] = state.by_provider.get(state.provider, 0) + 1
        outstanding = 0
    else:
        before = tracker.confirmed
        outstanding = send_articles(producer, tracker, to_send)
        delivered = tracker.confirmed - before
        state.sent += delivered
        state.by_provider[state.provider] = state.by_provider.get(state.provider, 0) + delivered
    cycle_ok = outstanding == 0
    if cycle_ok:
        truncated = news_sources.LAST_FETCH.get("truncated") and state.provider == "alpaca"
        cut = news_sources.LAST_FETCH.get("last_published_at") if truncated else None
        state.last_success_end = datetime.fromisoformat(cut.replace("Z", "+00:00")) if cut else end
        state.last_error = ""
    else:
        state.last_error = "Một số tin chưa gửi được lên Redpanda; sẽ gửi lại ở lượt sau"
    log.info("[%s] %d tin mới, xác nhận gửi %d (tổng %d); còn chờ gửi lại %d", state.provider, len(to_send),
             tracker.confirmed, state.sent, outstanding)
    return cycle_ok


def main() -> None:
    ap = argparse.ArgumentParser(description="Collect news -> Redpanda (news.raw)")
    ap.add_argument("--lookback-hours", type=float, default=24.0, help="Fetch news from the last N hours on first run")
    ap.add_argument("--interval", type=int, default=cfg.NEWS_POLL_SECONDS, help="Source polling interval in seconds")
    ap.add_argument("--source", choices=["auto", "alpaca", "yahoo"], default=cfg.NEWS_SOURCE)
    ap.add_argument("--overlap-seconds", type=int, default=cfg.NEWS_OVERLAP_SECONDS,
                    help="Re-query this many seconds before the last successful cut-off to catch late articles")
    ap.add_argument("--once", action="store_true", help="Run once and exit")
    ap.add_argument("--dry-run", action="store_true", help="Print without sending to Kafka")
    args = ap.parse_args()
    setup_logging()
    try:
        assert_experiment_symbols()
    except ValueError as exc:
        log_error(log, "E-S001", "%s", exc)
        sys.exit(2)

    try:
        from dotenv import dotenv_values
    except ImportError:
        dotenv_values = None

    missing = cfg.missing_aliases()
    if missing:
        log_warning(log, "E-B301", "Chưa có alias cho: %s (thêm vào aliases.json)", ", ".join(missing))

    producer = None
    if not args.dry_run:
        from confluent_kafka import Producer
        producer = Producer({"bootstrap.servers": cfg.KAFKA_BOOTSTRAP, "enable.idempotence": True,
                             "compression.type": "lz4", "linger.ms": 20})
    seen: set[tuple[str, str]] = set()
    try:
        existing = storage.load()
        if not existing.empty:
            seen.update(
                (str(news_id), str(symbol))
                for news_id, symbol in existing[["news_id", "symbol"]].dropna().itertuples(
                    index=False, name=None
                )
            )
    except Exception as exc:
        log.warning("Không đọc được danh sách tin đã lưu để khử trùng: %s", exc)
    state = CollectorState(default_start(args.lookback_hours), seen)
    started_ms = cfg.utc_now_ms()
    active_symbols = cfg.refresh_symbols()

    def status(running: bool) -> dict:
        t = state.tracker
        return {"running": running, "provider": state.provider, "started_ms": started_ms, "updated_ms": cfg.utc_now_ms(),
                "sent": state.sent, "errors": state.errors, "interval_s": args.interval, "by_provider": state.by_provider,
                "last_error": state.last_error, "symbols": active_symbols, "consecutive_failures": state.consecutive_failures,
                "delivery_confirmed": t.confirmed, "delivery_failed_events": t.failed_events,
                "delivery_dropped": t.dropped, "awaiting_retry": len(t.retry),
                "overlap_seconds": args.overlap_seconds,
                "query_start": cfg.iso_z(state.start), "last_success_end": cfg.iso_z(state.last_success_end)}

    try:
        while True:
            desired_symbols = cfg.refresh_symbols()
            if desired_symbols != active_symbols:
                active_symbols = desired_symbols
                state.initial_start = default_start(args.lookback_hours)
                state.last_success_end = state.initial_start
                log.info("Cập nhật danh sách mã thu thập tin: %s", ",".join(active_symbols))
            if dotenv_values is not None:
                values = dotenv_values(cfg.ROOT / ".env")
                cfg.ALPACA_API_KEY = (values.get("ALPACA_API_KEY") or "").strip()
                cfg.ALPACA_API_SECRET = (values.get("ALPACA_API_SECRET") or "").strip()
            run_cycle(state, active_symbols, args.source, args.overlap_seconds, producer)
            cfg.write_status(cfg.COLLECTOR_STATUS, status(True))
            if args.once:
                break
            time.sleep(next_sleep(args.interval, state.consecutive_failures))
    except KeyboardInterrupt:
        log.info("Dừng theo yêu cầu")
    finally:
        if producer is not None:
            producer.flush(10)
        cfg.write_status(cfg.COLLECTOR_STATUS, status(False))


if __name__ == "__main__":
    main()
