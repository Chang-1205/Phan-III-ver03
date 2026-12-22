"""Producer: đẩy giao dịch thật Alpaca vào topic stock.raw của Redpanda.

Nguồn duy nhất: Alpaca WebSocket với feed IEX.
Mặc định gửi vào Redpanda (KAFKA_BOOTSTRAP); --dry-run chỉ dùng để kiểm tra kết nối.

Thông điệp JSON (key = symbol):
  {"symbol","price","size","event_ms","ingest_ms"}
  event_ms  : thời điểm giao dịch (UTC, epoch ms)
  ingest_ms : thời điểm Producer nhận được (dùng đo độ trễ ở mục 3.6)
"""
from __future__ import annotations

import argparse
import asyncio
import csv
from collections import OrderedDict
import json
import logging
import os
import sys
import threading
import time
import uuid
from datetime import timezone
from pathlib import Path
from typing import BinaryIO

from modules.data_pipeline import config as cfg
from modules.data_pipeline.trade_dedup import AckStore, RecentTradeIds
from modules.logging_utils import log_error, setup_logging
from modules.symbols import assert_experiment_symbols

log = logging.getLogger("producer")


def acquire_run_lock() -> BinaryIO:
    """Prevent concurrent stock producers from sharing stock.raw."""
    path = cfg.DATA_DIR / ".producer.lock"
    lock = open(path, "a+b")
    lock.seek(0)
    if lock.read(1) == b"":
        lock.write(b"\0")
        lock.flush()
    lock.seek(0)
    try:
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        lock.close()
        raise RuntimeError("Một Producer khác đang chạy; hãy dừng nó trước khi khởi động lại.") from exc
    return lock


def release_run_lock(lock: BinaryIO) -> None:
    lock.seek(0)
    if os.name == "nt":
        import msvcrt

        msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)
    else:
        import fcntl

        fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
    lock.close()


def sync_stream_subscriptions(stream, handler, subscribed_symbols: list[str], desired_symbols: list[str]) -> list[str]:
    current = set(subscribed_symbols)
    desired = set(desired_symbols)
    added = [symbol for symbol in desired_symbols if symbol not in current]
    removed = [symbol for symbol in subscribed_symbols if symbol not in desired]
    if added:
        stream.subscribe_trades(handler, *added)
    if removed:
        stream.unsubscribe_trades(*removed)
    return desired_symbols.copy()


def rotate_legacy_raw_log() -> None:
    """Log thô cũ (không có data_source/run_id và chưa lọc theo ack) được đổi tên để không trộn với lần chạy mới."""
    path = cfg.RAW_LOG_CSV
    if not path.exists() or path.stat().st_size == 0:
        return
    with open(path, newline="", encoding="utf-8") as f:
        header = next(csv.reader(f), [])
    if header != cfg.RAW_LOG_COLUMNS:
        target = path.with_name(f"raw_trades_legacy_{cfg.utc_now_ms()}.csv")
        path.rename(target)
        log.warning("Log thô cũ có cột %s; đã đổi tên thành %s", header, target.name)


class Sink:
    """Bọc Kafka producer hoặc chế độ dry-run, đồng thời cập nhật file trạng thái."""

    def __init__(self, dry_run: bool, log_raw: bool = True):
        self.dry_run = dry_run
        self._raw_f = None
        self._raw_w = None
        self._raw_lock = threading.Lock()
        self.acked = 0
        self.raw_log_errors = 0
        self._seq = 0                       # số thứ tự giao dịch trong lần chạy này (phân định khi trùng event_ms)
        self.duplicates_skipped = 0
        # (symbol, trade_id) ĐÃ được Redpanda xác nhận; loại theo event_ms bằng hàng đợi ưu tiên (không theo thứ tự chèn)
        self._recent_ids = RecentTradeIds(cfg.TRADE_ID_DEDUP_SECONDS * 1000, cfg.TRADE_ID_DEDUP_MAX)
        self._acks: AckStore | None = None
        self.preloaded_ids = 0
        self._in_flight: set = set()                    # đã gửi, chưa có xác nhận
        self._ids_lock = threading.Lock()
        if log_raw:
            rotate_legacy_raw_log()
            self._acks = AckStore.open_resilient(cfg.PRODUCER_ACK_DB)    # không bao giờ ném lỗi: hỏng thì cách ly, lỗi quyền thì tắt
            self._acks.prune(cfg.utc_now_ms() - cfg.ACK_RETENTION_HOURS * 3_600_000)
            self.preloaded_ids = self._preload_recent_ids()
            new_file = not cfg.RAW_LOG_CSV.exists() or cfg.RAW_LOG_CSV.stat().st_size == 0
            self._raw_f = open(cfg.RAW_LOG_CSV, "a", newline="", encoding="utf-8")
            self._raw_w = csv.writer(self._raw_f)
            if new_file:
                self._raw_w.writerow(cfg.RAW_LOG_COLUMNS)
        self.sent = 0
        self.errors = 0
        self.per_symbol: dict[str, int] = {}
        self.last_event_ms = 0
        self.started_ms = cfg.utc_now_ms()
        self.run_id = uuid.uuid4().hex[:12]
        self._last_status = 0.0
        self.mode = ""
        self.session_state = "starting"
        self.feed = "iex"
        self.subscribed_symbols = cfg.SYMBOLS.copy()
        self._status_lock = threading.Lock()
        self._producer = None
        if not dry_run:
            from confluent_kafka import Producer

            self._producer = Producer(
                {
                    "bootstrap.servers": cfg.KAFKA_BOOTSTRAP,
                    "linger.ms": 20,
                    "compression.type": "lz4",
                    "enable.idempotence": True,
                }
            )

    def _log_raw(self, row: list) -> None:
        """Ghi một giao dịch vào log thô; chỉ gọi khi giao dịch đã được Redpanda xác nhận (hoặc dry-run)."""
        if self._raw_w is not None:
            try:
                with self._raw_lock:
                    self._raw_w.writerow(row)
            except (OSError, ValueError) as exc:        # đĩa đầy / file đã đóng: log thô thiếu dòng nhưng KHÔNG được làm sập luồng dữ liệu
                self.raw_log_errors += 1
                if self.raw_log_errors == 1 or self.raw_log_errors % 1000 == 0:
                    log_error(log, "E-A103", "Không ghi được raw_trades.csv (%d lần): %s", self.raw_log_errors, exc)
        self.acked += 1

    # ---- Khử trùng theo trade_id: CHỈ ghi nhớ sau khi Redpanda xác nhận --------------------------------------
    # Ba trạng thái của (symbol, trade_id): chưa thấy -> đang chờ xác nhận (_in_flight) -> đã xác nhận (_recent_ids).
    # Giao dịch đến lại khi còn "đang chờ" hoặc "đã xác nhận" thì bỏ (tránh đếm đôi sau khi Alpaca kết nối lại).
    # Gửi thất bại (callback lỗi, BufferError, lỗi tức thời) thì NHẢ khóa để bản gửi lại sau đó vẫn được nhận,
    # nếu không giao dịch bị mất vĩnh viễn dù chưa hề vào Redpanda.
    def _claim(self, symbol: str, trade_id: int) -> bool:
        if trade_id <= 0:
            return True                                # thiếu mã giao dịch: không khử trùng được
        key = (symbol, trade_id)
        with self._ids_lock:
            if key in self._recent_ids or key in self._in_flight:
                return False
            self._in_flight.add(key)
            return True

    def _confirm(self, symbol: str, trade_id: int, event_ms: int = 0) -> None:
        if trade_id <= 0:
            return
        key = (symbol, trade_id)
        with self._ids_lock:
            self._in_flight.discard(key)
            self._recent_ids.add(key, event_ms)
        if self._acks is not None:
            try:
                self._acks.add(symbol, trade_id, event_ms, cfg.utc_now_ms())  # ghi bền vững theo lô; add() vốn không ném lỗi
            except Exception as exc:  # noqa: BLE001 - lớp bảo vệ thứ hai: exception trong delivery callback sẽ nổi ra ở poll() và làm sập luồng
                log_error(log, "E-A103", "Lỗi bất ngờ khi ghi kho xác nhận: %s", exc)

    def _preload_recent_ids(self) -> int:
        """Nạp lại các (symbol, trade_id) ĐÃ xác nhận gần đây từ bảng producer_trade_acks để khử trùng xuyên qua lần khởi động lại.

        Chỉ nạp trong khoảng nhớ tính từ bây giờ: giao dịch cũ hơn mức đó nếu có đến lại cũng bị Flink loại vì quá muộn."""
        if self._acks is None:
            return 0
        cutoff = cfg.utc_now_ms() - cfg.TRADE_ID_DEDUP_SECONDS * 1000
        rows = self._acks.load_recent(cutoff)
        with self._ids_lock:
            for symbol, trade_id, event_ms in rows:
                self._recent_ids.add((symbol, trade_id), event_ms)
        return len(rows)

    def _release(self, symbol: str, trade_id: int) -> None:
        if trade_id > 0:
            with self._ids_lock:
                self._in_flight.discard((symbol, trade_id))

    def _on_delivery(self, err, msg, row: list | None = None) -> None:
        symbol, trade_id = (row[0], int(row[7])) if row is not None else (None, 0)
        if err is not None:
            self.errors += 1
            if row is not None:
                self._release(symbol, trade_id)
            log_error(log, "E-A101", "Gửi thất bại: %s", err)
            return
        if row is not None:
            self._confirm(symbol, trade_id, int(row[1]))
            self._log_raw(row)

    def send(self, symbol: str, price: float, size: int, event_ms: int, trade_id: int = 0) -> None:
        if not self._claim(symbol, trade_id):
            self.duplicates_skipped += 1
            return
        ingest_ms = cfg.utc_now_ms()
        self._seq += 1
        seq = self._seq
        payload = {
            "symbol": symbol,
            "price": price,
            "size": size,
            "event_ms": event_ms,
            "ingest_ms": ingest_ms,
            "data_source": self.mode,
            "run_id": self.run_id,
            "trade_id": trade_id,
            "seq": seq,
        }
        row = [symbol, event_ms, price, size, ingest_ms, self.mode, self.run_id, trade_id, seq]
        if self.dry_run:
            print(json.dumps(payload))
            self._on_delivery(None, None, row)         # dry-run coi như được xác nhận ngay
        else:
            # Chỉ giao dịch được Redpanda xác nhận mới vào raw_trades.csv và bộ nhớ khử trùng: đây là tập tham chiếu
            # để đánh giá Flink, nên giao dịch gửi lỗi (E-A101) không được tính là "Flink làm mất".
            def callback(err, msg, _row=row) -> None:
                self._on_delivery(err, msg, _row)

            value = json.dumps(payload).encode()
            failure = None
            for attempt in range(2):
                try:
                    self._producer.produce(cfg.TOPIC_RAW, key=symbol.encode(), value=value, on_delivery=callback)
                    failure = None
                    break
                except BufferError:
                    failure = "hàng đợi gửi cục bộ đầy"
                    self._producer.poll(1.0)            # xả hàng đợi rồi thử lại một lần
                except Exception as exc:  # noqa: BLE001 - KafkaException và lỗi gửi tức thời khác
                    failure = f"{type(exc).__name__}: {exc}"
                    break
            if failure is not None:
                self.errors += 1
                self._release(symbol, trade_id)         # chưa vào hàng đợi: bản gửi lại sau này vẫn được nhận
                log_error(log, "E-A101", "Không gửi được giao dịch %s #%s: %s", symbol, trade_id, failure)
                return
            self._producer.poll(0)
        self.sent += 1
        self.per_symbol[symbol] = self.per_symbol.get(symbol, 0) + 1
        self.last_event_ms = event_ms
        self._maybe_status(ingest_ms)

    def _maybe_status(self, now_ms: int, force: bool = False) -> None:
        if not force and time.time() - self._last_status < 1.0:
            return
        self._last_status = time.time()
        if self._raw_f is not None:
            try:
                self._raw_f.flush()              # raw_trades.csv: tối đa ~1 giây giao dịch chưa xuống đĩa nếu bị kill/mất điện
            except (OSError, ValueError):
                self.raw_log_errors += 1
        if self._acks is not None:
            self._acks.flush_if_due()
        cfg.write_status(cfg.PRODUCER_STATUS, self.status_payload(now_ms, running=True))

    def status_payload(self, now_ms: int | None = None, running: bool = True) -> dict:
        with self._status_lock:
            return {
                "mode": self.mode,
                "run_id": self.run_id,
                "running": running,
                "started_ms": self.started_ms,
                "updated_ms": now_ms or cfg.utc_now_ms(),
                "sent": self.sent,
                "acked": self.acked,
                "duplicates_skipped": self.duplicates_skipped,
                "preloaded_ids": self.preloaded_ids,
                "dedup_ids_in_memory": len(self._recent_ids),
                "ack_store": self._acks.status() if self._acks is not None else None,
                "raw_log_errors": self.raw_log_errors,
                "errors": self.errors,
                "per_symbol": self.per_symbol,
                "last_event_ms": self.last_event_ms,
                "feed": self.feed,
                "subscribed_symbols": self.subscribed_symbols.copy(),
                "session_state": self.session_state,
            }

    def set_subscribed_symbols(self, symbols: list[str]) -> None:
        with self._status_lock:
            self.subscribed_symbols = symbols.copy()

    def close(self) -> None:
        if self._producer is not None:
            self._producer.flush(10)           # chạy nốt các delivery callback để ghi log thô cho giao dịch cuối
        if self._raw_f is not None:
            self._raw_f.close()
        if self._acks is not None:
            self._acks.close()
        self.session_state = "stopped"
        cfg.write_status(cfg.PRODUCER_STATUS, self.status_payload(running=False))


# ----------------------------------------------------------------------- live
def run_live(sink: Sink) -> None:
    """Kết nối websocket Alpaca; tự kết nối lại với backoff khi lỗi."""
    from alpaca.data.enums import DataFeed
    from alpaca.data.live import StockDataStream
    try:
        from dotenv import dotenv_values
    except ImportError:
        dotenv_values = None

    sink.mode = "live"
    feed = DataFeed.IEX
    backoff = 2
    while True:
        if dotenv_values is not None:
            values = dotenv_values(cfg.ROOT / ".env")
            cfg.ALPACA_API_KEY = (values.get("ALPACA_API_KEY") or "").strip()
            cfg.ALPACA_API_SECRET = (values.get("ALPACA_API_SECRET") or "").strip()
        if not cfg.ALPACA_API_KEY or not cfg.ALPACA_API_SECRET:
            log.warning("Waiting for ALPACA_API_KEY and ALPACA_API_SECRET in the project .env file.")
            time.sleep(backoff)
            backoff = min(backoff * 2, 60)
            continue
        stream = StockDataStream(cfg.ALPACA_API_KEY, cfg.ALPACA_API_SECRET, feed=feed)
        sink.session_state = "waiting_for_market_data"
        heartbeat_stop = threading.Event()

        async def on_trade(trade) -> None:
            ts = trade.timestamp
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            sink.session_state = "receiving_trades"
            trade_id = getattr(trade, "id", None)   # mã giao dịch của sàn (tăng dần theo từng mã); thiếu thì 0
            sink.send(trade.symbol, float(trade.price), int(trade.size), int(ts.timestamp() * 1000),
                      int(trade_id) if trade_id is not None else 0)

        active_symbols = cfg.refresh_symbols()
        stream.subscribe_trades(on_trade, *active_symbols)
        sink.set_subscribed_symbols(active_symbols)
        try:
            log.info("Kết nối Alpaca (%s) cho %s", feed.value, ",".join(active_symbols))
            sink._maybe_status(cfg.utc_now_ms(), force=True)

            def heartbeat() -> None:
                while not heartbeat_stop.wait(5):
                    sink._maybe_status(cfg.utc_now_ms(), force=True)

            heartbeat_thread = threading.Thread(
                target=heartbeat, name="alpaca-status-heartbeat", daemon=True
            )
            symbol_watch_stop = threading.Event()

            def watch_symbols() -> None:
                nonlocal active_symbols
                while not symbol_watch_stop.wait(2):
                    try:
                        desired_symbols = cfg.refresh_symbols()
                        if desired_symbols == active_symbols:
                            continue
                        active_symbols = sync_stream_subscriptions(
                            stream, on_trade, active_symbols, desired_symbols
                        )
                        sink.set_subscribed_symbols(active_symbols)
                        log.info("Cập nhật đăng ký mã Alpaca: %s", ",".join(active_symbols))
                        sink._maybe_status(cfg.utc_now_ms(), force=True)
                    except (OSError, ValueError) as exc:
                        log.error("Không đọc/cập nhật được danh sách SYMBOLS: %s", exc)
                    except Exception:
                        log.exception("Lỗi khi cập nhật đăng ký mã trên Alpaca; sẽ thử lại.")

            symbol_watch_thread = threading.Thread(
                target=watch_symbols, name="alpaca-symbol-watcher", daemon=True
            )
            heartbeat_thread.start()
            symbol_watch_thread.start()
            try:
                stream.run()  # Chặn tới khi kết nối kết thúc/đứt.
            finally:
                heartbeat_stop.set()
                symbol_watch_stop.set()
                heartbeat_thread.join()
                symbol_watch_thread.join()
                sink.session_state = "reconnecting"
                sink._maybe_status(cfg.utc_now_ms(), force=True)
            log.warning("Stream kết thúc, kết nối lại sau %ss", backoff)
        except KeyboardInterrupt:
            raise
        except Exception as exc:
            heartbeat_stop.set()
            sink.session_state = "reconnecting"
            sink._maybe_status(cfg.utc_now_ms(), force=True)
            log.error("Lỗi stream: %s; kết nối lại sau %ss", exc, backoff)
        time.sleep(backoff)
        backoff = min(backoff * 2, 60)
        # alpaca-py dùng event loop riêng; tạo loop mới cho lần chạy kế tiếp
        asyncio.set_event_loop(asyncio.new_event_loop())


def main() -> None:
    ap = argparse.ArgumentParser(description="Alpaca live stock producer to Redpanda")
    ap.add_argument("--dry-run", action="store_true", help="Print events without sending to Kafka")
    ap.add_argument("--no-log-raw", action="store_true", help="Disable raw trade CSV logging")
    args = ap.parse_args()
    setup_logging()
    try:
        assert_experiment_symbols()
    except ValueError as exc:
        log_error(log, "E-S001", "%s", exc)
        sys.exit(2)
    lock = acquire_run_lock()
    sink = None
    try:
        sink = Sink(args.dry_run, log_raw=not args.no_log_raw)
        run_live(sink)
    except KeyboardInterrupt:
        log.info("Dừng theo yêu cầu")
    finally:
        if sink is not None:
            sink.close()
            log.info("Đã gửi %d bản ghi, lỗi %d", sink.sent, sink.errors)
        release_run_lock(lock)


if __name__ == "__main__":
    main()