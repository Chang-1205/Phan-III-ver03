"""Cấu hình chung cho Phần III.B (tin tức tài chính và phân tích cảm xúc).

Độc lập với Phần III.A: đọc bảng `agg_prices` trong SQLite của III.A; CSV chuẩn hoá
chỉ là fallback để nhập dữ liệu đã xuất. Mọi file do III.B tạo ra nằm trong data/news/.
"""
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

# ---- Đầu vào lấy từ III.A (chỉ đọc, không sửa) ----
PRICES_CSV = Path(os.getenv(
    "PRICES_CSV",
    str(ROOT / "data" / "stock" / "processed_prices.csv"),
)).expanduser()
PRICES_DB = ROOT / "data" / "stock" / "pipeline.db"             # bảng agg_prices (OHLC), tuỳ chọn

# ---- Đầu ra của III.B ----
NEWS_DIR = ROOT / "data" / "news"
NEWS_DIR.mkdir(parents=True, exist_ok=True)
NEWS_DB = NEWS_DIR / "news_sentiment.db"        # bảng news_scored
NEWS_CSV = NEWS_DIR / "news_sentiment.csv"      # bản xuất CSV của bảng trên
DAILY_BARS_CSV = NEWS_DIR / "daily_bars.csv"    # giá ngày (phân tích dài hạn)
GOLD_MINI_CSV = NEWS_DIR / "gold_mini.csv"      # bộ kiểm tra nhanh (do nhóm tự gán nhãn)
GOLD_TO_LABEL_CSV = NEWS_DIR / "gold_to_label.csv"
GOLD_LABELED_CSV = NEWS_DIR / "gold_labeled.csv"
EVAL_REPORT = NEWS_DIR / "evaluation_report.md"
DEAD_LETTER = NEWS_DIR / "dead_letter.jsonl"      # message/bài không xử lý được (cô lập, không làm kẹt worker)
SOURCE_LOG = NEWS_DIR / "source_log.jsonl"      # nhật ký mỗi lần gọi nguồn tin (thành công/lỗi, số tin)
COLLECTOR_STATUS = NEWS_DIR / "collector_status.json"
WORKER_STATUS = NEWS_DIR / "worker_status.json"
FINBERT_STATUS = NEWS_DIR / "finbert_status.json"
LEXICON_STATUS = NEWS_DIR / "lexicon_status.json"

# ---- Tham số ----
SYMBOLS = configured_symbols()
DEFAULT_ALIASES = {  # tên công ty dùng để đoán bài báo có nói về mã nào (5 mã mặc định)
    "AAPL": ["apple", "iphone", "tim cook"],
    "MSFT": ["microsoft", "azure", "copilot"],
    "NVDA": ["nvidia", "jensen huang", "blackwell"],
    "TSLA": ["tesla", "elon musk", "cybertruck"],
    "AMZN": ["amazon", "aws", "andy jassy"],
}


def load_aliases(path=None) -> dict[str, list[str]]:
    """Gộp alias mặc định với aliases.json ở thư mục gốc (mục trong file ghi đè/ bổ sung). File hỏng thì bỏ qua và cảnh báo."""
    import json
    merged = {k: list(v) for k, v in DEFAULT_ALIASES.items()}
    p = path or ROOT / "aliases.json"
    try:
        data = json.loads(Path(p).read_text(encoding="utf-8")) if Path(p).is_file() else {}
    except (OSError, json.JSONDecodeError) as exc:
        print(f"[cảnh báo] Không đọc được {p}: {exc}")
        data = {}
    for sym, names in data.items():
        if sym.startswith("_") or not isinstance(names, list):
            continue
        merged[sym.strip().upper()] = [str(n).strip().lower() for n in names if str(n).strip()]
    return merged


def missing_aliases(symbols=None, aliases=None) -> list[str]:
    """Mã đang dùng nhưng chưa có alias: mọi tin của mã đó chỉ đạt mức liên quan 'tag', kết quả kém tin cậy hơn."""
    aliases = aliases if aliases is not None else ALIASES
    return [s for s in (symbols if symbols is not None else SYMBOLS) if not aliases.get(s)]


ALIASES = load_aliases()
WINDOW_SECONDS = int(os.getenv("WINDOW_SECONDS", "60"))

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
TOPIC_NEWS_RAW = os.getenv("TOPIC_NEWS_RAW", "news.raw")
TOPIC_NEWS_SCORED = os.getenv("TOPIC_NEWS_SCORED", "news.scored")
NEWS_POLL_SECONDS = int(os.getenv("NEWS_POLL_SECONDS", "60"))
# Truy vấn chồng lấn: mỗi lượt lấy tin từ (mốc thành công gần nhất - NEWS_OVERLAP_SECONDS) để không sót tin đến muộn
# (nguồn có thể đăng tin với created_at cũ hơn thời điểm ta gọi). Trùng lặp được khử bằng (news_id, symbol).
NEWS_OVERLAP_SECONDS = int(os.getenv("NEWS_OVERLAP_SECONDS", "600"))
NEWS_MAX_SEND_ATTEMPTS = int(os.getenv("NEWS_MAX_SEND_ATTEMPTS", "5"))
NEWS_HTTP_RETRIES = int(os.getenv("NEWS_HTTP_RETRIES", "4"))

ALPACA_API_KEY = os.getenv("ALPACA_API_KEY", "")
ALPACA_API_SECRET = os.getenv("ALPACA_API_SECRET", "")
NEWS_SOURCE = os.getenv("NEWS_SOURCE", "auto").lower()          # auto | alpaca | yahoo
SENTIMENT_MODEL = os.getenv("SENTIMENT_MODEL", "auto").lower()  # auto | finbert | lexicon
FINBERT_NAME = os.getenv("FINBERT_NAME", "ProsusAI/finbert")

LABELS = ("negative", "neutral", "positive")
MIN_N_FOR_INFERENCE = 30   # số CỤM độc lập (mã x cửa sổ) tối thiểu; dưới ngưỡng này chỉ báo cáo mô tả, không kết luận thống kê
MIN_SESSIONS_FOR_INFERENCE = 5   # số phiên giao dịch (theo giờ New York) tối thiểu; ít hơn thì kết quả bị sự kiện thị trường chung chi phối


def refresh_symbols() -> list[str]:
    SYMBOLS[:] = configured_symbols()
    return SYMBOLS.copy()


def utc_now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def iso_z(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def write_status(path: Path, payload: dict) -> bool:
    """Ghi JSON trạng thái kiểu atomic; bị khoá (Windows) thì thử lại, không làm sập tiến trình."""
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
