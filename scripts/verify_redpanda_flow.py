"""Xác nhận dữ liệu thật đang chảy qua Redpanda: stock.raw (Producer) và stock.agg.1m (Flink), tuỳ chọn tin tức.

    python scripts/verify_redpanda_flow.py                # kiểm tra một lần
    python scripts/verify_redpanda_flow.py --wait 300     # chờ tối đa 300 giây tới khi cả hai topic có dữ liệu
    python scripts/verify_redpanda_flow.py --news         # kiểm tra thêm news.raw / news.scored

Chạy SAU KHI đã bật Redpanda, Producer và job Flink. Với mỗi topic: số message (từ low/high watermark), message mới nhất và
kiểm tra các trường bắt buộc. Thoát mã 1 nếu stock.raw hoặc stock.agg.1m rỗng/thiếu trường.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

RAW_FIELDS = {"symbol", "price", "size", "event_ms", "ingest_ms", "data_source", "run_id", "trade_id", "seq"}
AGG_FIELDS = {"symbol", "data_source", "run_id", "run_count", "window_start", "window_end", "open_price", "high_price",
              "low_price", "close_price", "volume", "trade_count", "last_event_ms", "last_ingest_ms"}


def missing_fields(message: dict, required: set[str]) -> list[str]:
    return sorted(required - set(message))


def validate_agg(message: dict) -> list[str]:
    """Trả về danh sách vấn đề của một message cửa sổ giá (rỗng = hợp lệ)."""
    problems = [f"thiếu trường {f}" for f in missing_fields(message, AGG_FIELDS)]
    if not problems:
        o, h, l, c = (message[k] for k in ("open_price", "high_price", "low_price", "close_price"))
        if not (l <= min(o, c) and h >= max(o, c)):
            problems.append("OHLC không nhất quán (low/high không bao open/close)")
        if message["trade_count"] < 1 or message["volume"] < 1:
            problems.append("trade_count/volume < 1")
    return problems


def topic_stats(consumer, topic: str) -> tuple[int, dict | None]:
    """(số message còn lưu, message cuối cùng đã giải mã) cho mọi partition."""
    from confluent_kafka import TopicPartition
    md = consumer.list_topics(topic, timeout=10).topics.get(topic)
    if md is None or md.error is not None:
        return 0, None
    total, newest = 0, None
    for pid in md.partitions:
        lo, hi = consumer.get_watermark_offsets(TopicPartition(topic, pid), timeout=10)
        total += max(hi - lo, 0)
        if hi > lo:
            consumer.assign([TopicPartition(topic, pid, hi - 1)])
            msg = consumer.poll(5.0)
            if msg is not None and not msg.error():
                try:
                    cand = json.loads(msg.value())
                except (json.JSONDecodeError, UnicodeDecodeError):
                    cand = None
                if cand is not None and (newest is None or cand.get("event_ms", cand.get("last_event_ms", 0))
                                         >= newest.get("event_ms", newest.get("last_event_ms", 0))):
                    newest = cand
            consumer.unassign()
    return total, newest


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--wait", type=int, default=0, help="Chờ tối đa N giây cho tới khi có dữ liệu")
    ap.add_argument("--news", action="store_true", help="Kiểm tra thêm news.raw và news.scored")
    args = ap.parse_args()
    from confluent_kafka import Consumer

    from modules.data_pipeline import config as cfg
    consumer = Consumer({"bootstrap.servers": cfg.KAFKA_BOOTSTRAP, "group.id": "verify-redpanda-flow",
                         "enable.auto.commit": False, "auto.offset.reset": "latest"})
    targets = [(cfg.TOPIC_RAW, RAW_FIELDS, True), (cfg.TOPIC_AGG, AGG_FIELDS, True)]
    if args.news:
        targets += [("news.raw", {"id", "headline", "published_at", "symbols"}, False),
                    ("news.scored", {"news_id", "symbol", "label", "model"}, False)]
    deadline = time.time() + args.wait
    while True:
        results, failed = [], False
        for topic, fields, required in targets:
            count, newest = topic_stats(consumer, topic)
            problems = [f"thiếu trường {f}" for f in missing_fields(newest, fields)] if newest else []
            if topic == cfg.TOPIC_AGG and newest and not problems:
                problems = validate_agg(newest)
            ok = count > 0 and not problems
            failed |= required and not ok
            results.append((topic, count, newest, problems, ok, required))
        if not failed or time.time() >= deadline:
            break
        time.sleep(5)
    for topic, count, newest, problems, ok, required in results:
        tag = "ĐẠT " if ok else ("LỖI " if required else "CHƯA CÓ")
        sample = (f"; mới nhất: symbol={newest.get('symbol')} run_id={newest.get('run_id', '-')}" if newest and 'symbol' in newest
                  else "")
        print(f"{tag} {topic}: {count:,} message còn lưu{sample}" + (f"; vấn đề: {', '.join(problems)}" if problems else ""))
    consumer.close()
    print("ĐẠT: có dữ liệu ở stock.raw và stock.agg.1m." if not failed else "LỖI: stock.raw hoặc stock.agg.1m rỗng/sai định dạng.")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
