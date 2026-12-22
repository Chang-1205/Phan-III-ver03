"""Tạo 2 topic của III.B trên cùng broker Redpanda với III.A: news.raw và news.scored.

Chạy: python -m modules.sentiment.create_topics
(Tương đương: docker exec -it redpanda-0 rpk topic create news.raw -p 3)
"""
from __future__ import annotations

from confluent_kafka.admin import AdminClient, NewTopic

from modules.sentiment import config as cfg


def main() -> None:
    admin = AdminClient({"bootstrap.servers": cfg.KAFKA_BOOTSTRAP})
    topics = [NewTopic(cfg.TOPIC_NEWS_RAW, num_partitions=3, replication_factor=1),
              NewTopic(cfg.TOPIC_NEWS_SCORED, num_partitions=1, replication_factor=1)]
    for name, fut in admin.create_topics(topics).items():
        try:
            fut.result()
            print(f"Đã tạo topic {name}")
        except Exception as exc:  # topic đã tồn tại cũng rơi vào đây
            print(f"Topic {name}: {exc}")


if __name__ == "__main__":
    main()
