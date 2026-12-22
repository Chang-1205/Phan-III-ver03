"""Worker cảm xúc (Consumer của III.B): đọc news.raw, tiền xử lý, chấm điểm, ghi SQLite/CSV
và phát kết quả sang topic news.scored.

Độ tin cậy (at-least-once, ghi idempotent):
  - Tắt auto commit. Offset chỉ được commit SAU KHI cả lô đã được lưu vào SQLite và kết quả đã được
    xác nhận gửi lên news.scored (delivery callback). Tiến trình chết giữa chừng thì lô được đọc lại.
  - Lưu theo khóa (news_id, symbol, model) với INSERT OR REPLACE nên đọc lại không sinh dòng trùng.
  - Lỗi tạm thời (SQLite bị khoá, gửi news.scored thất bại): seek về đầu lô, chờ rồi thử lại, không commit.
  - Lỗi xử lý do chính nội dung tin (message không phải JSON, bài làm hỏng tiền xử lý/mô hình): cô lập từng
    bài, ghi vào data/news/dead_letter.jsonl rồi mới commit để không kẹt vĩnh viễn.
  - Phạm vi ngôn ngữ: FinBERT chỉ chấm tiếng Anh (xem pipeline.py); bản ghi bị bỏ qua được đếm trong trạng thái.

Vì tin nằm sẵn trong Redpanda, có thể đọc lại từ đầu bằng một mô hình khác (--from-beginning --model lexicon)
để so sánh FinBERT với từ điển mà không cần gọi lại nguồn tin.

Chạy: python -m modules.sentiment.sentiment_worker [--model auto|finbert|lexicon] [--from-beginning]
"""
from __future__ import annotations

import argparse
import json
import logging
import sqlite3
import sys
import time

from modules.logging_utils import log_error, log_warning, setup_logging
from modules.sentiment import config as cfg
from modules.sentiment.pipeline import process_articles
from modules.sentiment.sentiment import get_analyzer
from modules.symbols import assert_experiment_symbols

log = logging.getLogger("sentiment_worker")

RETRY_SLEEP_S = 5.0
MAX_BACKOFF_S = 60.0


class RetryableError(RuntimeError):
    """Lỗi tạm thời: không commit, đọc lại lô sau một khoảng chờ."""


def dead_letter(kind: str, payload, reason: str, path=None) -> None:
    entry = {"ts_ms": cfg.utc_now_ms(), "kind": kind, "reason": reason[:300],
             "payload": payload if isinstance(payload, (dict, list)) else str(payload)[:2000]}
    try:
        with open(path or cfg.DEAD_LETTER, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except OSError:
        log.warning("Không ghi được dead-letter %s", path or cfg.DEAD_LETTER)


def parse_messages(msgs, path=None) -> tuple[list[dict], int]:
    """Giải mã JSON từng message; message hỏng vào dead-letter. Trả về (bài báo hợp lệ, số message hỏng)."""
    articles, bad = [], 0
    for m in msgs:
        try:
            doc = json.loads(m.value())
            if not isinstance(doc, dict):
                raise ValueError("bài báo phải là object JSON")
            articles.append(doc)
        except (json.JSONDecodeError, UnicodeDecodeError, ValueError, TypeError) as exc:
            bad += 1
            log_warning(log, "E-B201", "Bỏ qua message lỗi định dạng: %s", exc)
            dead_letter("invalid_json", m.value() if m.value() is not None else "", str(exc), path)
    return articles, bad


def offsets_to_commit(msgs, tp_factory=None):
    """Offset kế tiếp (max+1) của từng partition trong lô; chỉ gọi sau khi lô đã xử lý xong."""
    if tp_factory is None:
        from confluent_kafka import TopicPartition as tp_factory
    highest: dict[tuple[str, int], int] = {}
    for m in msgs:
        key = (m.topic(), m.partition())
        highest[key] = max(highest.get(key, -1), m.offset())
    return [tp_factory(t, p, off + 1) for (t, p), off in sorted(highest.items())]


def seek_to_batch_start(consumer, msgs, tp_factory=None) -> None:
    """Đưa consumer về offset đầu tiên của lô để đọc lại khi xử lý thất bại."""
    if tp_factory is None:
        from confluent_kafka import TopicPartition as tp_factory
    lowest: dict[tuple[str, int], int] = {}
    for m in msgs:
        key = (m.topic(), m.partition())
        lowest[key] = min(lowest.get(key, m.offset()), m.offset())
    for (t, p), off in lowest.items():
        consumer.seek(tp_factory(t, p, off))


PRODUCE_LOCAL_RETRIES = 5


def produce_with_backpressure(producer, topic: str, key: bytes, value: bytes, on_delivery, retries: int = PRODUCE_LOCAL_RETRIES) -> str | None:
    """Gọi produce() và xử lý lỗi TỨC THỜI (khác với lỗi báo qua delivery callback).

    - BufferError: hàng đợi cục bộ của librdkafka đầy -> poll() để xả bớt rồi thử lại (backpressure), tối đa `retries` lần.
    - KafkaException/lỗi khác (ví dụ topic không hợp lệ, message quá lớn): không thể thử lại bằng cách chờ.
    Trả về None nếu produce thành công, ngược lại chuỗi mô tả lỗi để gọi lại coi là gửi thất bại (không commit).
    """
    for attempt in range(retries + 1):
        try:
            producer.produce(topic, key=key, value=value, on_delivery=on_delivery)
            return None
        except BufferError:
            if attempt == retries:
                return "BufferError: hàng đợi gửi đầy sau %d lần xả" % retries
            producer.poll(min(0.2 * (attempt + 1), 2.0))      # xả hàng đợi rồi thử lại
        except Exception as exc:  # noqa: BLE001 - KafkaException và mọi lỗi gửi tức thời khác
            return f"{type(exc).__name__}: {exc}"
    return "không rõ"


def deliver_scored(producer, scored: list[dict], topic: str, timeout: float = 15.0) -> int:
    """Gửi kết quả sang news.scored và chờ xác nhận. Trả về số bản ghi gửi thất bại (tức thời + qua callback)."""
    failures: list[str] = []

    def on_delivery(err, msg) -> None:
        if err is not None:
            failures.append(str(err))

    for r in scored:
        immediate = produce_with_backpressure(producer, topic, r["symbol"].encode(),
                                              json.dumps(r, ensure_ascii=False).encode(), on_delivery)
        if immediate:
            failures.append(immediate)
            continue                    # bản ghi này không vào hàng đợi; lô sẽ bị đọc lại vì failures > 0
        producer.poll(0)
    remaining = producer.flush(timeout)
    if remaining:
        failures.extend(["flush timeout"] * int(remaining))
    if failures:
        log_error(log, "E-B204", "Gửi %d/%d bản ghi sang %s thất bại: %s", len(failures), len(scored), topic,
                  failures[0])
    return len(failures)


def process_batch(articles: list[dict], analyzer, producer, stats: dict) -> list[dict]:
    """Xử lý một lô: lưu SQLite rồi gửi news.scored. Lỗi tạm thời -> RetryableError (không commit)."""
    try:
        scored = process_articles(articles, analyzer, stats=stats)
    except sqlite3.OperationalError as exc:  # CSDL bị khoá/đầy: tạm thời
        raise RetryableError(f"SQLite: {exc}") from exc
    if scored and deliver_scored(producer, scored, cfg.TOPIC_NEWS_SCORED):
        raise RetryableError("gửi news.scored chưa được xác nhận")
    return scored


def isolate_and_process(articles: list[dict], analyzer, producer, stats: dict, path=None) -> list[dict]:
    """Lô thất bại không do lỗi tạm thời: xử lý từng bài, bài nào hỏng thì vào dead-letter."""
    scored: list[dict] = []
    for art in articles:
        try:
            scored.extend(process_batch([art], analyzer, producer, stats))
        except RetryableError:
            raise
        except Exception as exc:  # noqa: BLE001 - mọi lỗi nội dung đều phải cô lập, không làm kẹt worker
            stats["dead_lettered"] = stats.get("dead_lettered", 0) + 1
            log_error(log, "E-B203", "Bài %s bị loại sau khi cô lập: %s", art.get("id", "?"), exc)
            dead_letter("processing_error", art, str(exc), path)
    return scored


def handle_batch(consumer, msgs, analyzer, producer, stats: dict) -> bool:
    """Xử lý một lô message và commit offset khi (và chỉ khi) thành công. Trả về True nếu đã commit."""
    valid = [m for m in msgs if not m.error()]
    for m in msgs:
        if m.error():
            log.error("Lỗi Kafka: %s", m.error())
    if not valid:
        return False
    articles, bad = parse_messages(valid)
    stats["dead_lettered"] = stats.get("dead_lettered", 0) + bad
    scored: list[dict] = []
    if articles:
        t0 = time.time()
        try:
            scored = process_batch(articles, analyzer, producer, stats)
        except RetryableError as exc:
            stats["retries"] = stats.get("retries", 0) + 1
            log_error(log, "E-B202", "Lô %d tin chưa lưu được (%s); không commit, sẽ đọc lại", len(valid), exc)
            seek_to_batch_start(consumer, valid)
            return False
        except Exception as exc:  # noqa: BLE001
            log_warning(log, "E-B203", "Lô lỗi xử lý (%s); cô lập từng bài", exc)
            try:
                scored = isolate_and_process(articles, analyzer, producer, stats)
            except RetryableError as exc2:
                stats["retries"] = stats.get("retries", 0) + 1
                log_error(log, "E-B202", "Lô chưa lưu được (%s); không commit, sẽ đọc lại", exc2)
                seek_to_batch_start(consumer, valid)
                return False
        stats["last_batch_ms"] = round((time.time() - t0) * 1000, 1)
    stats["received"] = stats.get("received", 0) + len(articles)
    stats["written"] = stats.get("written", 0) + len(scored)
    consumer.commit(offsets=offsets_to_commit(valid), asynchronous=False)
    stats["committed_batches"] = stats.get("committed_batches", 0) + 1
    return True


def main() -> None:
    ap = argparse.ArgumentParser(description="Sentiment worker: news.raw -> SQLite/CSV + news.scored")
    ap.add_argument("--model", choices=["auto", "finbert", "lexicon"], default=cfg.SENTIMENT_MODEL)
    ap.add_argument("--from-beginning", action="store_true", help="Read the topic from the beginning")
    ap.add_argument("--batch", type=int, default=16, help="Maximum articles per scoring batch")
    args = ap.parse_args()
    setup_logging()
    try:
        assert_experiment_symbols()
    except ValueError as exc:
        log_error(log, "E-S001", "%s", exc)
        sys.exit(2)

    from confluent_kafka import Consumer, Producer

    missing = cfg.missing_aliases()
    if missing:
        log_warning(log, "E-B301", "Chưa có alias cho: %s (thêm vào aliases.json)", ", ".join(missing))
    analyzer = get_analyzer(args.model)
    consumer = Consumer({"bootstrap.servers": cfg.KAFKA_BOOTSTRAP,
                         "group.id": f"sentiment-{analyzer.name}-live" + ("-from-beginning" if args.from_beginning else ""),
                         "auto.offset.reset": "earliest" if args.from_beginning else "latest",
                         "enable.auto.commit": False})
    consumer.subscribe([cfg.TOPIC_NEWS_RAW])
    producer = Producer({"bootstrap.servers": cfg.KAFKA_BOOTSTRAP, "enable.idempotence": True})
    started_ms, last_status = cfg.utc_now_ms(), 0.0
    stats: dict = {}
    backoff = RETRY_SLEEP_S
    log.info("Mô hình: %s (ngôn ngữ: %s). Đang nghe %s", analyzer.name,
             ",".join(sorted(getattr(analyzer, "supported_languages", {"*"}))), cfg.TOPIC_NEWS_RAW)

    def status(running: bool) -> dict:
        return {"running": running, "model": analyzer.name, "started_ms": started_ms,
                "updated_ms": cfg.utc_now_ms(), "received": stats.get("received", 0),
                "written": stats.get("written", 0), "last_batch_ms": stats.get("last_batch_ms"),
                "committed_batches": stats.get("committed_batches", 0), "retries": stats.get("retries", 0),
                "dead_lettered": stats.get("dead_lettered", 0),
                "skipped_language": stats.get("skipped_language", 0),
                "supported_languages": sorted(getattr(analyzer, "supported_languages", [])),
                "symbols": cfg.SYMBOLS.copy()}

    def publish_status(running: bool) -> None:
        payload = status(running)
        cfg.write_status(cfg.WORKER_STATUS, payload)
        if analyzer.name == "finbert":
            cfg.write_status(cfg.FINBERT_STATUS, payload)
        elif analyzer.name == "lexicon":
            cfg.write_status(cfg.LEXICON_STATUS, payload)

    try:
        while True:
            cfg.refresh_symbols()
            msgs = consumer.consume(num_messages=args.batch, timeout=2.0)
            if msgs:
                if handle_batch(consumer, msgs, analyzer, producer, stats):
                    backoff = RETRY_SLEEP_S
                else:
                    time.sleep(backoff)
                    backoff = min(backoff * 2, MAX_BACKOFF_S)
            if time.time() - last_status > 1.0:
                last_status = time.time()
                publish_status(True)
    except KeyboardInterrupt:
        pass
    finally:
        publish_status(False)
        producer.flush(10)
        consumer.close()
        log.info("Đã nhận %d bài, ghi %d bản ghi, commit %d lô", stats.get("received", 0),
                 stats.get("written", 0), stats.get("committed_batches", 0))


if __name__ == "__main__":
    main()
