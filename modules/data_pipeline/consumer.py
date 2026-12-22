"""Consumer: đọc stock.agg.1m (kết quả của Flink) và ghi vào SQLite.

Khử trùng theo (symbol, timestamp): chạy lại hay nhận lại message không sinh dòng trùng.
SQLite là nguồn dữ liệu chính; dashboard có thể xuất CSV khi cần trao đổi/báo cáo.

Chạy: python -m modules.data_pipeline.consumer
"""
from __future__ import annotations

import argparse
import json
import sys
import logging
import math
import sqlite3
import time
from datetime import datetime, timezone

from modules.data_pipeline import config as cfg
from modules.logging_utils import log_error, log_warning, setup_logging
from modules.symbols import assert_experiment_symbols

log = logging.getLogger("consumer")

SCHEMA = """
CREATE TABLE IF NOT EXISTS agg_prices (
    symbol TEXT NOT NULL,
    timestamp TEXT NOT NULL,
    price REAL, volume INTEGER,
    open REAL, high REAL, low REAL, trade_count INTEGER,
    last_event_ms INTEGER, last_ingest_ms INTEGER, written_ms INTEGER,
    data_source TEXT NOT NULL DEFAULT 'legacy',
    run_id TEXT NOT NULL DEFAULT 'legacy',
    run_count INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (symbol, timestamp)
)
"""
INDEXES = (
    "CREATE INDEX IF NOT EXISTS idx_agg_timestamp ON agg_prices (timestamp)",
    "CREATE INDEX IF NOT EXISTS idx_agg_run ON agg_prices (data_source, run_id, timestamp)",
)


def connect_db(path=None) -> sqlite3.Connection:
    """Mở SQLite với WAL + busy_timeout để Consumer ghi trong lúc Streamlit đọc không bị khoá."""
    con = sqlite3.connect(path or cfg.SQLITE_PATH, timeout=10)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.execute("PRAGMA busy_timeout=10000")
    return con


def record_invalid(raw: bytes | str | None, reason: str, path=None) -> None:
    """Ghi bản ghi lỗi vào dead-letter (JSONL) để thống kê và điều tra; không bao giờ làm sập Consumer."""
    try:
        text = raw.decode("utf-8", "replace") if isinstance(raw, (bytes, bytearray)) else str(raw)
        entry = {"ts_ms": cfg.utc_now_ms(), "reason": reason[:300], "payload": text[:2000]}
        with open(path or cfg.INVALID_LOG, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except OSError:
        log.warning("Không ghi được %s", path or cfg.INVALID_LOG)


def parse_ts_to_iso_z(value: str) -> str:
    """'2026-12-14 14:31:00.000' (Flink, UTC) hoặc ISO -> '2026-12-14T14:31:00Z'."""
    v = value.strip().replace("T", " ").replace("Z", "")
    dt = datetime.fromisoformat(v)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class Writer:
    def __init__(self, db_path=None) -> None:
        self.db = connect_db(db_path)
        self.db.execute(SCHEMA)
        columns = {row[1] for row in self.db.execute("PRAGMA table_info(agg_prices)")}
        if "data_source" not in columns:
            self.db.execute("ALTER TABLE agg_prices ADD COLUMN data_source TEXT NOT NULL DEFAULT 'legacy'")
        if "run_id" not in columns:
            self.db.execute("ALTER TABLE agg_prices ADD COLUMN run_id TEXT NOT NULL DEFAULT 'legacy'")
        if "run_count" not in columns:
            self.db.execute("ALTER TABLE agg_prices ADD COLUMN run_count INTEGER NOT NULL DEFAULT 1")
        for stmt in INDEXES:  # sau bước migrate vì index dùng cột data_source/run_id
            self.db.execute(stmt)
        self.db.commit()
        self.seen: set[tuple[str, str]] = set()
        for symbol, timestamp in self.db.execute("SELECT symbol, timestamp FROM agg_prices"):
            self.seen.add((symbol, timestamp))
        self.written = 0
        self.duplicates = 0
        self.invalid = 0
        self.per_symbol: dict[str, int] = {}
        self.lat_e2e: list[float] = []     # ghi file - thời điểm giao dịch cuối của cửa sổ
        self.lat_window: list[float] = []  # ghi file - thời điểm kết thúc cửa sổ
        self.last_written_ms = 0
        self.last_window_end = ""
        self.last_data_source = "live"
        self.last_run_id = "awaiting-first-window"

    def handle(self, rec: dict) -> bool:
        if not isinstance(rec, dict):
            raise ValueError("Bản ghi Flink phải là object JSON")
        try:
            cfg.refresh_symbols()
            symbol = rec["symbol"]
            if symbol not in cfg.SYMBOLS:
                raise ValueError(f"Mã cổ phiếu không được cấu hình: {symbol}")
            ts = parse_ts_to_iso_z(rec["window_end"])
            price = float(rec["close_price"])
            volume = int(rec["volume"])
            open_price = float(rec["open_price"])
            high_price = float(rec["high_price"])
            low_price = float(rec["low_price"])
            trade_count = int(rec["trade_count"])
            last_event_ms = int(rec["last_event_ms"]) if rec.get("last_event_ms") is not None else None
            last_ingest_ms = int(rec["last_ingest_ms"]) if rec.get("last_ingest_ms") is not None else None
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            raise ValueError(f"Bản ghi giá thiếu trường hoặc sai kiểu: {exc}") from exc
        values = (price, open_price, high_price, low_price)
        if not all(math.isfinite(value) and value > 0 for value in values):
            raise ValueError("Giá phải là số hữu hạn lớn hơn 0")
        if low_price > min(open_price, price) or high_price < max(open_price, price) or low_price > high_price:
            raise ValueError("OHLC không nhất quán")
        if volume < 0 or trade_count <= 0:
            raise ValueError("Khối lượng phải không âm và trade_count phải dương")
        if any(value is not None and value <= 0 for value in (last_event_ms, last_ingest_ms)):
            raise ValueError("Timestamp sự kiện/ingest phải là millisecond UTC dương")
        key = (symbol, ts)
        if key in self.seen:
            self.duplicates += 1
            return False
        now_ms = cfg.utc_now_ms()
        end_ms = int(datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp() * 1000)
        data_source = rec.get("data_source") or "legacy"
        run_id = rec.get("run_id") or "legacy"
        run_count = int(rec.get("run_count") or 1)
        if not isinstance(data_source, str) or not isinstance(run_id, str):
            raise ValueError("data_source và run_id phải là chuỗi")

        # INSERT OR IGNORE: chạy lại / nhận lại message / hai Consumer cùng chạy đều không ghi trùng ở mức CSDL.
        cur = self.db.execute(
            "INSERT OR IGNORE INTO agg_prices "
            "(symbol, timestamp, price, volume, open, high, low, trade_count, last_event_ms, "
            "last_ingest_ms, written_ms, data_source, run_id, run_count) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (symbol, ts, price, volume, open_price, high_price, low_price, trade_count,
             last_event_ms, last_ingest_ms, now_ms, data_source, run_id, run_count),
        )
        self.db.commit()
        self.seen.add(key)
        if cur.rowcount == 0:
            self.duplicates += 1
            return False

        self.written += 1
        self.per_symbol[symbol] = self.per_symbol.get(symbol, 0) + 1
        self.last_written_ms = now_ms
        self.last_window_end = ts
        self.last_data_source = data_source
        self.last_run_id = run_id
        self.lat_window.append(now_ms - end_ms)
        if last_event_ms is not None:
            self.lat_e2e.append(now_ms - last_event_ms)
        return True

    def status(self, running: bool = True) -> dict:
        def avg(xs: list[float]) -> float | None:
            return round(sum(xs[-200:]) / len(xs[-200:]), 1) if xs else None

        producer_status = cfg.read_status(cfg.PRODUCER_STATUS)
        run_id = self.last_run_id
        if self.written == 0 and producer_status.get("mode") == "live":
            run_id = producer_status.get("run_id", run_id)
        return {
            "running": running,
            "updated_ms": cfg.utc_now_ms(),
            "written": self.written,
            "duplicates": self.duplicates,
            "invalid": self.invalid,
            "per_symbol": self.per_symbol,
            "last_written_ms": self.last_written_ms,
            "last_window_end": self.last_window_end,
            "data_source": self.last_data_source,
            "run_id": run_id,
            "avg_latency_window_ms": avg(self.lat_window),
            "avg_latency_e2e_ms": avg(self.lat_e2e),
        }


def main() -> None:
    ap = argparse.ArgumentParser(description="Consumer stock.agg.1m -> SQLite")
    ap.add_argument("--from-beginning", action="store_true", help="Read topic from the beginning")
    args = ap.parse_args()
    setup_logging()
    try:
        assert_experiment_symbols()
    except ValueError as exc:
        log_error(log, "E-S001", "%s", exc)
        sys.exit(2)

    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": cfg.KAFKA_BOOTSTRAP,
            "group.id": "csv-writer-live" + ("-from-beginning" if args.from_beginning else ""),
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([cfg.TOPIC_AGG])
    w = Writer()
    last_status = 0.0
    log.info("Đang nghe topic %s, ghi vào SQLite %s", cfg.TOPIC_AGG, cfg.SQLITE_PATH)
    try:
        import time

        while True:
            msg = consumer.poll(1.0)
            if msg is not None:
                if msg.error():
                    log.error("Lỗi Kafka: %s", msg.error())
                else:
                    try:
                        rec = json.loads(msg.value())
                        if w.handle(rec):
                            log.info("Ghi %s %s close=%s vol=%s", rec["symbol"], w.last_window_end,
                                     rec["close_price"], rec["volume"])
                    except (json.JSONDecodeError, KeyError, TypeError, UnicodeDecodeError, ValueError) as exc:
                        w.invalid += 1
                        record_invalid(msg.value(), str(exc))
                        log_warning(log, "E-A201", "Bỏ qua bản ghi lỗi: %s", exc)
                    # sqlite3.Error KHÔNG bị bắt: tiến trình dừng trước khi commit nên offset không tiến
                    # và lần chạy lại sẽ đọc lại message này (E-A202). Chỉ commit khi đã ghi/loại bản ghi xong.
                    consumer.commit(message=msg, asynchronous=False)
            if time.time() - last_status > 1.0:
                last_status = time.time()
                cfg.write_status(cfg.CONSUMER_STATUS, w.status())
    except KeyboardInterrupt:
        pass
    finally:
        cfg.write_status(cfg.CONSUMER_STATUS, w.status(running=False))
        consumer.close()
        log.info("Đã ghi %d dòng, bỏ qua %d dòng trùng", w.written, w.duplicates)


if __name__ == "__main__":
    main()