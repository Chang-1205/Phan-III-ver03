"""Cấu hình chung cho pipeline giá cổ phiếu (Phần III.A)."""
from __future__ import annotations

import json
import os
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

from modules.symbols import configured_symbols

try:  # python-dotenv là tuỳ chọn
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover
    load_dotenv = None

ROOT = Path(__file__).resolve().parents[2]
if load_dotenv:
    load_dotenv(ROOT / ".env")

# STOCK_DATA_DIR chỉ dùng để cô lập các lần chạy thử/diễn tập (scripts/drill_redpanda_flink.py); lần chạy chính thức để mặc định.
DATA_DIR = Path(os.getenv("STOCK_DATA_DIR") or ROOT / "data" / "stock")
DATA_DIR.mkdir(parents=True, exist_ok=True)

# CSV là bản xuất tùy chọn để trao đổi; luồng chính lưu trong SQLite.
PROCESSED_CSV = DATA_DIR / "processed_prices.csv"
CSV_COLUMNS = ["symbol", "timestamp", "price", "volume", "data_source", "run_id", "trade_count"]

# File mở rộng cho báo cáo và giám sát (không thuộc hợp đồng)
SQLITE_PATH = DATA_DIR / "pipeline.db"
RAW_LOG_CSV = DATA_DIR / "raw_trades.csv"  # log giao dịch thô do Producer ghi SAU KHI Redpanda xác nhận (delivery callback), dùng để đối chiếu ở mục 3.6
RAW_LOG_COLUMNS = ["symbol", "event_ms", "price", "size", "ingest_ms", "data_source", "run_id", "trade_id", "seq"]
EVAL_REPORT = DATA_DIR / "evaluation_report.md"
PRODUCER_STATUS = DATA_DIR / "producer_status.json"
CONSUMER_STATUS = DATA_DIR / "consumer_status.json"
FLINK_STATUS = DATA_DIR / "flink_status.json"
INVALID_LOG = DATA_DIR / "invalid_records.jsonl"  # bản ghi giá lỗi do Consumer loại (dead-letter)
LATE_REPORT_JSON = DATA_DIR / "late_data_report.json"

SYMBOLS = configured_symbols()
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
TOPIC_RAW = os.getenv("TOPIC_RAW", "stock.raw")
TOPIC_AGG = os.getenv("TOPIC_AGG", "stock.agg.1m")
TOPIC_PARTITIONS = int(os.getenv("TOPIC_PARTITIONS", "3"))
# Khử trùng giao dịch theo (symbol, trade_id): chỉ cần nhớ trong khoảng thời gian sự kiện còn có thể thay đổi kết quả của Flink.
# Giao dịch đến lại muộn hơn cửa sổ + watermark sẽ bị Flink loại vì quá muộn, nên mặc định 900 giây (15 phút) là dư; không cần
# giới hạn theo số lượng. TRADE_ID_DEDUP_MAX chỉ là trần an toàn cho bộ nhớ.
TRADE_ID_DEDUP_SECONDS = int(os.getenv("TRADE_ID_DEDUP_SECONDS", "900"))
TRADE_ID_DEDUP_MAX = int(os.getenv("TRADE_ID_DEDUP_MAX", "1000000"))
PRODUCER_ACK_DB = DATA_DIR / "producer_acks.db"        # bảng producer_trade_acks: giao dịch đã được Redpanda xác nhận (xem trade_dedup.AckStore)
ACK_RETENTION_HOURS = int(os.getenv("ACK_RETENTION_HOURS", "48"))   # xóa bản ghi xác nhận cũ hơn mức này khi khởi động
WINDOW_SECONDS = int(os.getenv("WINDOW_SECONDS", "60"))
WATERMARK_SECONDS = int(os.getenv("WATERMARK_SECONDS", "5"))

ALPACA_API_KEY = os.getenv("ALPACA_API_KEY", "")
ALPACA_API_SECRET = os.getenv("ALPACA_API_SECRET", "")

FLINK_KAFKA_JAR = os.getenv("FLINK_KAFKA_JAR", str(ROOT / "jars" / "flink-sql-connector-kafka.jar"))
FLINK_PARALLELISM = int(os.getenv("FLINK_PARALLELISM", "3"))

# Checkpoint và phục hồi của Flink (P0 III.A)
FLINK_CHECKPOINT_DIR = Path(os.getenv("FLINK_CHECKPOINT_DIR", str(DATA_DIR / "flink_checkpoints"))).expanduser()
FLINK_CHECKPOINT_INTERVAL_MS = int(os.getenv("FLINK_CHECKPOINT_INTERVAL_MS", "10000"))
FLINK_CHECKPOINTS_RETAINED = int(os.getenv("FLINK_CHECKPOINTS_RETAINED", "3"))
FLINK_RESTART_ATTEMPTS = int(os.getenv("FLINK_RESTART_ATTEMPTS", "10"))
FLINK_RESTART_DELAY_S = int(os.getenv("FLINK_RESTART_DELAY_S", "10"))


def refresh_symbols() -> list[str]:
    SYMBOLS[:] = configured_symbols()
    return SYMBOLS.copy()


def utc_now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def iso_z(ms: int) -> str:
    """Epoch milli -> '2026-12-14T14:31:00Z' (đúng định dạng trong file phân công)."""
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def write_status(path: Path, payload: dict) -> bool:
    """Ghi file JSON trạng thái theo kiểu atomic để Streamlit không đọc phải file dở.

    Trên Windows, os.replace bị PermissionError nếu file đích đang được process khác (Streamlit)
    mở đọc đúng lúc đó. File trạng thái chỉ phục vụ giám sát nên: thử lại vài lần, nếu vẫn bị
    khoá thì bỏ qua lần này (không được làm sập Producer/Consumer). Trả về True nếu ghi được.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    for attempt in range(6):
        fd, tmp = tempfile.mkstemp(dir=path.parent, suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(payload, f, ensure_ascii=False)
            os.replace(tmp, path)
            return True
        except PermissionError:
            time.sleep(0.05 * (attempt + 1))
        finally:
            if os.path.exists(tmp):
                try:
                    os.unlink(tmp)
                except OSError:
                    pass
    return False


def read_status(path: Path) -> dict:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError):
        return {}