"""Khử trùng giao dịch theo (symbol, trade_id): bộ nhớ gần đây và kho xác nhận bền vững.

RecentTradeIds  : bảng tra cứu ID + hàng đợi ưu tiên (min-heap) theo THỜI GIAN SỰ KIỆN. Loại phần tử theo event_ms chứ không theo
                  thứ tự chèn, nên giao dịch đến muộn (chèn sau nhưng event_ms cũ) vẫn hết hạn đúng lúc, và khi chạm trần số lượng thì
                  ID cũ nhất theo event_ms bị loại trước (không phải ID mới).
AckStore        : bảng SQLite `producer_trade_acks(symbol, trade_id, event_ms, acked_at)` khóa chính (symbol, trade_id), ghi theo lô,
                  dùng để nạp lại bộ nhớ khi Producer khởi động lại. Mức bền vững xem docstring AckStore.
"""
from __future__ import annotations

import heapq
import itertools
import logging
import sqlite3
import threading
import time
from pathlib import Path

from modules.logging_utils import log_error, log_warning

log = logging.getLogger("ack_store")

ACK_SCHEMA = """
CREATE TABLE IF NOT EXISTS producer_trade_acks (
    symbol   TEXT    NOT NULL,
    trade_id INTEGER NOT NULL,
    event_ms INTEGER NOT NULL,
    acked_at INTEGER NOT NULL,
    PRIMARY KEY (symbol, trade_id)
) WITHOUT ROWID
"""
ACK_INDEX = "CREATE INDEX IF NOT EXISTS idx_acks_event ON producer_trade_acks (event_ms)"


class RecentTradeIds:
    """Tập (symbol, trade_id) đã xác nhận, giới hạn theo khoảng thời gian sự kiện và trần số lượng. KHÔNG tự khóa luồng (người dùng giữ khóa)."""

    def __init__(self, horizon_ms: int, max_size: int):
        self.horizon_ms = horizon_ms
        self.max_size = max_size
        self._events: dict[tuple[str, int], int] = {}
        self._heap: list[tuple[int, int, tuple[str, int]]] = []     # (event_ms, thứ tự chèn, khóa)
        self._counter = itertools.count()
        self.newest_event_ms = 0

    def __contains__(self, key) -> bool:
        return key in self._events

    def __len__(self) -> int:
        return len(self._events)

    def add(self, key: tuple[str, int], event_ms: int) -> None:
        if key in self._events:
            return                                    # đã có (ví dụ nạp lại từ kho): không đẩy thêm vào heap
        self._events[key] = event_ms
        heapq.heappush(self._heap, (event_ms, next(self._counter), key))
        self.newest_event_ms = max(self.newest_event_ms, event_ms)
        self.evict()

    def evict(self) -> None:
        """Loại ID hết hạn (event_ms < mới nhất - khoảng nhớ) rồi loại ID CŨ NHẤT THEO event_ms cho tới khi không vượt trần."""
        cutoff = self.newest_event_ms - self.horizon_ms
        while self._heap:
            event_ms, _, key = self._heap[0]
            if self._events.get(key) != event_ms:     # mục lỗi thời (đã bị thay/loại trước đó)
                heapq.heappop(self._heap)
                continue
            if event_ms < cutoff or len(self._events) > self.max_size:
                heapq.heappop(self._heap)
                del self._events[key]
                continue
            break

    def oldest_event_ms(self) -> int | None:
        self.evict()
        return self._heap[0][0] if self._heap else None


CORRUPT_MARKERS = ("not a database", "malformed", "encrypted")      # lỗi SQLite cho thấy file hỏng (khác lỗi quyền/khóa/đầy đĩa)


class AckStore:
    """Kho SQLite các giao dịch đã được Redpanda xác nhận (nguồn sự thật để khử trùng xuyên qua lần khởi động lại).

    Mức bền vững (nói rõ để không hiểu nhầm):
      - Ghi theo LÔ (mặc định 100 bản ghi hoặc 1 giây), `journal_mode=WAL`, `synchronous=NORMAL`: mỗi lô là một giao dịch SQLite
        nguyên tử, tiến trình bị kill/crash không làm hỏng CSDL và không để lại bản ghi dở dang; mất tối đa lô chưa flush.
      - Mất điện đột ngột (chưa fsync) có thể mất các lô gần nhất (cỡ vài giây). Hậu quả: ít ID hơn trong kho; chỉ gây trùng nếu Alpaca
        gửi lại đúng các giao dịch đó sau khi Producer khởi động lại, điều Alpaca không làm (không phát lại lịch sử).
      - Giao dịch không có trade_id (bằng 0) không được lưu vì không có khóa.

    Xử lý lỗi (kho KHÔNG BAO GIỜ được làm sập Producer; khử trùng xuyên restart là tính năng phụ, truyền dữ liệu là việc chính):
      - Mở được nhưng file hỏng ("not a database", "malformed"): đổi tên thành `<file>.corrupt-<thời điểm>` rồi tạo kho mới (state "ok",
        `quarantined_to` ghi đường dẫn). Lỗi khác (không có quyền, thư mục chỉ đọc, ổ đĩa không truy cập được): kho chuyển sang "disabled", không lưu gì.
      - Ghi lô lỗi (đĩa đầy, bị khóa, I/O): lô được GIỮ trong bộ đệm, state "degraded", thử lại với thời gian chờ tăng dần (1, 2, 4... tối đa 30 giây); bộ đệm
        có trần `max_buffer` (cũ nhất bị bỏ trước, đếm ở `dropped`) để không tràn bộ nhớ. Ghi lại được thì state về "ok".
      - Mọi phương thức công khai đều không ném lỗi SQLite ra ngoài; trạng thái, số lần lỗi, số bản ghi bị bỏ và lỗi gần nhất nằm trong `status()` và
        file `producer_status.json` (khoá `ack_store`). Khi state khác "ok", khử trùng xuyên khởi động lại bị suy giảm (vẫn khử trùng trong bộ nhớ).
    """

    def __init__(self, path: Path, batch: int = 100, interval_s: float = 1.0, max_buffer: int = 50_000):
        self.path = Path(path)
        self.batch, self.interval_s, self.max_buffer = batch, interval_s, max_buffer
        self._lock = threading.Lock()
        self._buffer: list[tuple[str, int, int, int]] = []
        self._last_flush = time.monotonic()
        self._retry_after = 0.0
        self._backoff = 1.0
        self._last_log = 0.0
        self.state = "ok"
        self.last_error: str | None = None
        self.flush_failures = 0
        self.dropped = 0
        self.quarantined_to: str | None = None
        self._db: sqlite3.Connection | None = None
        self._open()

    # ------------------------------------------------------------------ mở kho
    def _open(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(self.path, timeout=10, check_same_thread=False)
        try:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA synchronous=NORMAL")
            db.execute("PRAGMA busy_timeout=10000")
            db.execute(ACK_SCHEMA)
            db.execute(ACK_INDEX)
            db.commit()
        except Exception:
            db.close()
            raise
        self._db = db

    @classmethod
    def open_resilient(cls, path: Path, **kw) -> "AckStore":
        """Mở kho; không bao giờ ném lỗi. File hỏng thì cách ly và tạo mới; lỗi khác thì trả về kho ở trạng thái 'disabled'."""
        path = Path(path)
        try:
            return cls(path, **kw)
        except (sqlite3.DatabaseError, OSError) as exc:
            message = str(exc).lower()
            if isinstance(exc, sqlite3.DatabaseError) and any(m in message for m in CORRUPT_MARKERS) and path.exists():
                target = path.with_name(f"{path.name}.corrupt-{int(time.time())}")
                try:
                    path.rename(target)
                    for suffix in ("-wal", "-shm"):
                        extra = path.with_name(path.name + suffix)
                        if extra.exists():
                            extra.rename(target.with_name(target.name + suffix))
                    store = cls(path, **kw)
                    store.quarantined_to = str(target)
                    log_error(log, "E-A103", "Kho xác nhận %s bị hỏng (%s); đã cách ly thành %s và tạo kho mới", path, exc, target.name)
                    return store
                except (sqlite3.Error, OSError) as exc2:
                    exc = exc2
            store = cls.__new__(cls)
            store._init_disabled(path, kw, f"{type(exc).__name__}: {exc}")
            log_error(log, "E-A103", "Không mở được kho xác nhận %s (%s); khử trùng xuyên khởi động lại bị TẮT, khử trùng trong bộ nhớ vẫn hoạt động", path, exc)
            return store

    def _init_disabled(self, path: Path, kw: dict, reason: str) -> None:
        self.path = path
        self.batch, self.interval_s, self.max_buffer = kw.get("batch", 100), kw.get("interval_s", 1.0), kw.get("max_buffer", 50_000)
        self._lock = threading.Lock()
        self._buffer, self._last_flush, self._retry_after, self._backoff, self._last_log = [], time.monotonic(), 0.0, 1.0, 0.0
        self.state, self.last_error, self.flush_failures, self.dropped, self.quarantined_to = "disabled", reason, 0, 0, None
        self._db = None

    # ------------------------------------------------------------------ ghi
    def add(self, symbol: str, trade_id: int, event_ms: int, acked_at: int) -> None:
        """Ghi nhận một giao dịch đã xác nhận. Không bao giờ ném lỗi (được gọi trong delivery callback)."""
        if trade_id <= 0 or self._db is None:
            return
        try:
            with self._lock:
                self._buffer.append((symbol, int(trade_id), int(event_ms), int(acked_at)))
                now = time.monotonic()
                if now >= self._retry_after and (len(self._buffer) >= self.batch or now - self._last_flush >= self.interval_s):
                    self._flush_locked()
                self._trim_locked()
        except Exception as exc:  # noqa: BLE001 - lớp bảo vệ cuối cùng: lỗi bất ngờ cũng không được làm sập callback
            self._record_failure(exc)

    def flush_if_due(self) -> None:
        with self._lock:
            now = time.monotonic()
            if self._buffer and now >= self._retry_after and now - self._last_flush >= self.interval_s:
                self._flush_locked()

    def flush(self) -> bool:
        """Ghi ngay bộ đệm. Trả về True nếu đã ghi hết (hoặc không có gì để ghi)."""
        with self._lock:
            return self._flush_locked()

    def _flush_locked(self) -> bool:
        if self._db is None:
            self._buffer.clear()
            return False
        if self._buffer:
            try:
                with self._db:                                # một giao dịch nguyên tử cho cả lô; lỗi thì tự rollback
                    self._db.executemany("INSERT OR IGNORE INTO producer_trade_acks (symbol, trade_id, event_ms, acked_at) VALUES (?,?,?,?)",
                                         self._buffer)
            except sqlite3.Error as exc:
                self._record_failure(exc)
                return False
            self._buffer.clear()
        if self.state == "degraded":
            log_warning(log, "E-A103", "Kho xác nhận đã ghi lại được bình thường")
        self.state, self.last_error, self._backoff, self._retry_after = "ok", None, 1.0, 0.0
        self._last_flush = time.monotonic()
        return True

    def _record_failure(self, exc: Exception) -> None:
        self.flush_failures += 1
        self.last_error = f"{type(exc).__name__}: {exc}"
        if self.state != "disabled":
            self.state = "degraded"
        now = time.monotonic()
        self._retry_after = now + self._backoff
        self._backoff = min(self._backoff * 2, 30.0)
        self._last_flush = now
        if now - self._last_log >= 30.0 or self.flush_failures == 1:
            self._last_log = now
            log_error(log, "E-A103", "Ghi kho xác nhận %s thất bại (lần %d, giữ %d bản ghi trong bộ đệm, thử lại sau %.0fs): %s",
                      self.path.name, self.flush_failures, len(self._buffer), self._retry_after - now, self.last_error)

    def _trim_locked(self) -> None:
        over = len(self._buffer) - self.max_buffer
        if over > 0:
            del self._buffer[:over]                           # bỏ bản ghi CŨ NHẤT trước
            self.dropped += over

    # ------------------------------------------------------------------ đọc / bảo trì (không bao giờ ném lỗi)
    def load_recent(self, cutoff_ms: int) -> list[tuple[str, int, int]]:
        if self._db is None:
            return []
        self.flush()
        try:
            with self._lock:
                return list(self._db.execute("SELECT symbol, trade_id, event_ms FROM producer_trade_acks WHERE event_ms >= ? ORDER BY event_ms",
                                             (cutoff_ms,)))
        except sqlite3.Error as exc:
            with self._lock:
                self._record_failure(exc)
            return []

    def prune(self, before_ms: int) -> int:
        """Xóa bản ghi có event_ms cũ hơn mốc (giữ kho nhỏ). Trả về số dòng đã xóa (0 nếu lỗi)."""
        if self._db is None:
            return 0
        self.flush()
        try:
            with self._lock, self._db:
                return self._db.execute("DELETE FROM producer_trade_acks WHERE event_ms < ?", (before_ms,)).rowcount
        except sqlite3.Error as exc:
            with self._lock:
                self._record_failure(exc)
            return 0

    def pending(self) -> int:
        """Số xác nhận còn nằm trong bộ đệm, chưa ghi xuống SQLite."""
        with self._lock:
            return len(self._buffer)

    def count(self) -> int:
        if self._db is None:
            return 0
        self.flush()
        try:
            with self._lock:
                return self._db.execute("SELECT COUNT(*) FROM producer_trade_acks").fetchone()[0]
        except sqlite3.Error:
            return 0

    def status(self) -> dict:
        with self._lock:
            return {"state": self.state, "last_error": self.last_error, "flush_failures": self.flush_failures,
                    "dropped": self.dropped, "pending": len(self._buffer), "quarantined_to": self.quarantined_to}

    def close(self) -> None:
        with self._lock:
            try:
                self._flush_locked()
            finally:
                if self._db is not None:
                    try:
                        self._db.close()
                    except sqlite3.Error:
                        pass
                    self._db = None
