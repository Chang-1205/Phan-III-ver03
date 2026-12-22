"""Kiểm thử tích hợp với Redpanda (và Flink) thật — tự động BỎ QUA nếu không có môi trường.

Chạy:  docker compose up -d && RUN_INTEGRATION=1 python -m pytest tests/test_integration_redpanda.py -v
Flink: cần thêm `pip install apache-flink`, Java 17 hoặc 21 và file jars/flink-sql-connector-kafka.jar;
       đặt RUN_FLINK_INTEGRATION=1 để chạy bài kiểm tra Flink (mất ~1-2 phút).

Các bài kiểm tra dùng topic có hậu tố ngẫu nhiên nên không đụng dữ liệu thật của dự án.
"""
from __future__ import annotations

import json
import os
import socket
import time
import uuid

import pytest

from modules.data_pipeline import config as acfg
from modules.sentiment import config as ncfg

RUN = os.getenv("RUN_INTEGRATION") == "1"


def _broker_up() -> bool:
    host, _, port = acfg.KAFKA_BOOTSTRAP.rpartition(":")
    try:
        with socket.create_connection((host or "localhost", int(port)), timeout=1):
            return True
    except OSError:
        return False


pytestmark = pytest.mark.skipif(not (RUN and _broker_up()),
                                reason="Đặt RUN_INTEGRATION=1 và bật Redpanda (docker compose up -d) để chạy")


@pytest.fixture()
def topic():
    from confluent_kafka.admin import AdminClient, NewTopic
    name = f"it.news.{uuid.uuid4().hex[:8]}"
    admin = AdminClient({"bootstrap.servers": acfg.KAFKA_BOOTSTRAP})
    for fut in admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)]).values():
        fut.result(10)
    yield name
    admin.delete_topics([name])


def test_collector_delivery_callbacks_confirm_real_broker(topic):
    from confluent_kafka import Producer
    from modules.sentiment.news_collector import DeliveryTracker, send_articles

    seen: set = set()
    tracker = DeliveryTracker(seen)
    items = [({"id": f"it:{i}", "headline": "x"}, {(f"it:{i}", "AAPL")}) for i in range(20)]
    outstanding = send_articles(Producer({"bootstrap.servers": acfg.KAFKA_BOOTSTRAP}), tracker, items, topic=topic)
    assert outstanding == 0 and tracker.confirmed == 20 and len(seen) == 20


def test_manual_commit_resumes_from_committed_offset(topic):
    """Commit thủ công: sau khi 'chết' trước commit, consumer mới đọc lại; sau khi commit, đọc tiếp phần còn lại."""
    from confluent_kafka import Consumer, Producer
    from modules.sentiment.sentiment_worker import offsets_to_commit

    prod = Producer({"bootstrap.servers": acfg.KAFKA_BOOTSTRAP})
    for i in range(10):
        prod.produce(topic, key=str(i), value=json.dumps({"i": i}))
    prod.flush(10)
    group = f"it-{uuid.uuid4().hex[:6]}"
    conf = {"bootstrap.servers": acfg.KAFKA_BOOTSTRAP, "group.id": group, "auto.offset.reset": "earliest",
            "enable.auto.commit": False}

    def read(n):
        c = Consumer(conf)
        c.subscribe([topic])
        got, deadline = [], time.time() + 20
        while len(got) < n and time.time() < deadline:
            got += [m for m in c.consume(n - len(got), 1.0) if not m.error()]
        return c, got

    c1, first = read(5)
    assert [json.loads(m.value())["i"] for m in first] == [0, 1, 2, 3, 4]
    c1.close()                                      # chết KHÔNG commit
    c2, again = read(5)
    assert [json.loads(m.value())["i"] for m in again] == [0, 1, 2, 3, 4]
    c2.commit(offsets=offsets_to_commit(again), asynchronous=False)
    c2.close()
    c3, rest = read(5)
    assert [json.loads(m.value())["i"] for m in rest] == [5, 6, 7, 8, 9]
    c3.close()


@pytest.mark.skipif(os.getenv("RUN_FLINK_INTEGRATION") != "1", reason="Đặt RUN_FLINK_INTEGRATION=1 (cần PyFlink, Java, JAR)")
def test_flink_checkpoint_directory_is_created():
    """Chạy job Flink vài chục giây rồi kiểm tra có checkpoint hoàn tất để khôi phục (thủ công bổ sung: kill -9 rồi chạy lại)."""
    import subprocess
    import sys

    from modules.data_pipeline.flink_job import latest_checkpoint

    proc = subprocess.Popen([sys.executable, "-m", "modules.data_pipeline.flink_job", "--fresh"])
    try:
        deadline = time.time() + 120
        while time.time() < deadline and latest_checkpoint(acfg.FLINK_CHECKPOINT_DIR) is None:
            time.sleep(3)
        assert latest_checkpoint(acfg.FLINK_CHECKPOINT_DIR) is not None
    finally:
        proc.terminate()
        proc.wait(30)
