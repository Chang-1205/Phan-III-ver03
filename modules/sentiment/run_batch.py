"""Chế độ trực tiếp, KHÔNG cần Kafka: nguồn tin (hoặc file) -> tiền xử lý -> chấm cảm xúc -> SQLite/CSV.

Dùng khi chưa bật Redpanda, để lấy tin lịch sử, hoặc để chạy lại bằng mô hình khác.

  python -m modules.sentiment.run_batch --lookback-hours 48                # lấy tin rồi chấm điểm
  python -m modules.sentiment.run_batch --lookback-hours 48 --model lexicon
  python -m modules.sentiment.run_batch --input data/news/my_articles.jsonl  # đọc file JSONL bài báo đã chuẩn hóa
"""
from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

from modules.sentiment import config as cfg
from modules.sentiment.news_sources import default_start, fetch_news
from modules.sentiment.pipeline import process_articles
from modules.sentiment.sentiment import get_analyzer


def main() -> None:
    ap = argparse.ArgumentParser(description="News -> sentiment -> SQLite/CSV (no Kafka)")
    ap.add_argument("--lookback-hours", type=float, default=24.0)
    ap.add_argument("--source", choices=["auto", "alpaca", "yahoo"], default=cfg.NEWS_SOURCE)
    ap.add_argument("--model", choices=["auto", "finbert", "lexicon"], default=cfg.SENTIMENT_MODEL)
    ap.add_argument("--input", type=Path, help="JSONL file with one normalized article per line")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    if args.input:
        articles = [json.loads(line) for line in args.input.read_text(encoding="utf-8").splitlines() if line.strip()]
        provider = "file"
    else:
        articles, provider = fetch_news(cfg.SYMBOLS, default_start(args.lookback_hours), source=args.source)
    analyzer = get_analyzer(args.model)
    scored = process_articles(articles, analyzer)
    print(f"Nguồn: {provider} | mô hình: {analyzer.name} | {len(articles)} bài -> {len(scored)} bản ghi -> {cfg.NEWS_DB.name}")


if __name__ == "__main__":
    main()
