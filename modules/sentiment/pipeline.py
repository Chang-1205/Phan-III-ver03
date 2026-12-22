"""Lõi xử lý của III.B: bài báo thô -> tiền xử lý -> chấm cảm xúc -> lưu.

Hàm `process_articles` dùng chung cho chế độ Kafka (sentiment_worker) và chế độ trực tiếp (run_batch),
nên hai chế độ cho kết quả giống hệt nhau.

Phạm vi ngôn ngữ: mỗi bộ phân tích khai báo `supported_languages`. FinBERT (ProsusAI) chỉ nhận tiếng Anh;
bản ghi tiếng Việt/ngôn ngữ khác KHÔNG được chấm bằng FinBERT (không ghi dòng "finbert" cho chúng) mà
được đếm vào `stats["skipped_language"]`. Bộ từ điển nhận cả tiếng Anh và tiếng Việt.
"""
from __future__ import annotations

import logging

from modules.sentiment import config as cfg
from modules.sentiment import storage
from modules.sentiment.preprocess import preprocess
from modules.sentiment.sentiment import supports_language

log = logging.getLogger("pipeline")


def score_rows(rows: list[dict], analyzer) -> list[dict]:
    results = analyzer.analyze([r["text"] for r in rows])
    scored = []
    for r, s in zip(rows, results):
        d = {k: v for k, v in r.items() if k != "text"}
        d.update(s)
        scored.append(d)
    return scored


def split_by_language(rows: list[dict], analyzer) -> tuple[list[dict], list[dict]]:
    """Tách (hợp lệ, bị bỏ qua) theo phạm vi ngôn ngữ của bộ phân tích."""
    ok, skipped = [], []
    for r in rows:
        (ok if supports_language(analyzer, r.get("language", "en")) else skipped).append(r)
    return ok, skipped


def process_articles(articles: list[dict], analyzer, db_path=None, export: bool = True,
                     stats: dict | None = None) -> list[dict]:
    rows = preprocess(articles)
    eligible, skipped = split_by_language(rows, analyzer)
    scored = score_rows(eligible, analyzer) if eligible else []
    storage.upsert(scored, db_path)
    if export and scored and db_path is None:
        storage.export_csv()
    if stats is not None:
        stats["rows"] = stats.get("rows", 0) + len(rows)
        stats["skipped_language"] = stats.get("skipped_language", 0) + len(skipped)
    if skipped:
        langs = sorted({r.get("language", "?") for r in skipped})
        log.info("%s bỏ qua %d bản ghi ngoài phạm vi ngôn ngữ (%s)", getattr(analyzer, "name", "?"),
                 len(skipped), ",".join(langs))
    log.info("Nhận %d bài, giữ %d bản ghi (bài x mã), đã chấm bằng %s", len(articles), len(scored),
             getattr(analyzer, "name", "?"))
    return scored
