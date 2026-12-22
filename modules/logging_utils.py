"""Chuẩn hóa log và mã lỗi cho toàn bộ pipeline (P2: dễ giám sát).

Định dạng log thống nhất:  2026-12-18 10:00:00,123 ERROR [consumer] [E-A201] nội dung...
Mã lỗi gồm: E-A### (III.A: giá), E-B### (III.B: tin tức), E-S### (hệ thống/cấu hình).
Tra cứu bảng mã lỗi trong docs/SCHEMA_VA_LUONG_DU_LIEU.md.
"""
from __future__ import annotations

import logging

LOG_FORMAT = "%(asctime)s %(levelname)s [%(name)s] %(message)s"

ERROR_CODES: dict[str, str] = {
    "E-S001": "Chưa chọn mã cổ phiếu hoặc vượt quá 30 mã",
    "E-S002": "Không kết nối được Redpanda/Kafka",
    "E-A101": "Producer: gửi giao dịch lên stock.raw thất bại (delivery callback)",
    "E-A102": "Producer: Alpaca WebSocket lỗi hoặc thiếu khóa API",
    "E-A103": "Producer: kho xác nhận giao dịch (producer_acks.db) lỗi hoặc suy giảm; khử trùng xuyên khởi động lại bị ảnh hưởng, truyền dữ liệu vẫn chạy",
    "E-A201": "Consumer: bản ghi cửa sổ giá sai định dạng/không hợp lệ (đã ghi invalid_records.jsonl)",
    "E-A202": "Consumer: lỗi ghi SQLite, offset không được commit",
    "E-A301": "Flink: không khởi tạo được job (thiếu PyFlink hoặc JAR)",
    "E-A302": "Flink: job lỗi khi khôi phục checkpoint (chạy lại với --fresh để bỏ checkpoint cũ)",
    "E-B101": "Collector: nguồn tin không truy cập được sau khi đã retry",
    "E-B102": "Collector: gửi tin lên news.raw thất bại (delivery callback), sẽ gửi lại",
    "E-B103": "Collector: tin bị loại sau khi vượt số lần gửi lại tối đa (ghi dead-letter)",
    "E-B201": "Worker: message news.raw không phải JSON hợp lệ (ghi dead-letter)",
    "E-B202": "Worker: lô tin xử lý/lưu thất bại, offset không được commit và sẽ đọc lại",
    "E-B203": "Worker: lô tin vượt số lần thử tối đa (ghi dead-letter, commit để không kẹt)",
    "E-B301": "Mã cổ phiếu chưa có alias công ty (thêm vào aliases.json); tin của mã đó chỉ đạt mức liên quan 'tag'",
    "E-B204": "Worker: gửi kết quả sang news.scored thất bại",
}


def setup_logging(level: int = logging.INFO) -> None:
    logging.basicConfig(level=level, format=LOG_FORMAT)


def log_error(logger: logging.Logger, code: str, message: str, *args, exc_info=False) -> None:
    """Ghi log ERROR kèm mã lỗi chuẩn; mã lạ là lỗi lập trình nên ném KeyError sớm."""
    if code not in ERROR_CODES:
        raise KeyError(code)
    logger.error("[%s] " + message, code, *args, exc_info=exc_info)


def log_warning(logger: logging.Logger, code: str, message: str, *args) -> None:
    if code not in ERROR_CODES:
        raise KeyError(code)
    logger.warning("[%s] " + message, code, *args)
