"""Lưu tin tức đã chấm điểm: SQLite (nguồn chính) và CSV (bản xuất để xem/nộp).

Khóa chính (news_id, symbol, model): một tin có thể được chấm bằng nhiều mô hình (FinBERT, từ điển)
để so sánh; chạy lại hoặc nhận lại message không sinh dòng trùng.
"""
from __future__ import annotations

import sqlite3
import time
from datetime import datetime, timezone

import pandas as pd

from modules.sentiment import config as cfg

COLUMNS = ["news_id", "symbol", "published_at", "provider", "source", "headline", "summary", "url",
           "relevance", "language", "label", "p_neg", "p_neu", "p_pos", "score", "model", "scored_at"]
CSV_COLUMNS = ["symbol", "published_at", "headline", "source", "label", "score", "p_pos", "p_neu", "p_neg",
               "model", "relevance", "url", "news_id"]

SCHEMA = """
CREATE TABLE IF NOT EXISTS news_scored (
    news_id TEXT NOT NULL, symbol TEXT NOT NULL, published_at TEXT NOT NULL,
    provider TEXT, source TEXT, headline TEXT, summary TEXT, url TEXT, relevance TEXT, language TEXT,
    label TEXT, p_neg REAL, p_neu REAL, p_pos REAL, score REAL, model TEXT NOT NULL, scored_at TEXT,
    PRIMARY KEY (news_id, symbol, model)
)"""


INDEXES = (
    "CREATE INDEX IF NOT EXISTS idx_news_published ON news_scored (published_at)",
    "CREATE INDEX IF NOT EXISTS idx_news_symbol_time ON news_scored (symbol, published_at)",
    "CREATE INDEX IF NOT EXISTS idx_news_model ON news_scored (model, published_at)",
)


def connect(path=None) -> sqlite3.Connection:
    """Mở SQLite (WAL + busy_timeout), tạo bảng, migrate cột mới và tạo index (tối ưu truy vấn khi dữ liệu tăng)."""
    con = sqlite3.connect(path or cfg.NEWS_DB, timeout=10)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.execute("PRAGMA busy_timeout=10000")
    con.execute(SCHEMA)
    if "language" not in {row[1] for row in con.execute("PRAGMA table_info(news_scored)")}:
        con.execute("ALTER TABLE news_scored ADD COLUMN language TEXT")
    for stmt in INDEXES:
        con.execute(stmt)
    con.commit()
    return con


def upsert(rows: list[dict], path=None) -> int:
    if not rows:
        return 0
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    with connect(path) as con:
        con.executemany(
            f"INSERT OR REPLACE INTO news_scored ({','.join(COLUMNS)}) VALUES ({','.join('?' * len(COLUMNS))})",
            [tuple(({**r, 'scored_at': r.get('scored_at', now)}).get(c) for c in COLUMNS) for r in rows],
        )
    return len(rows)


def load(
    path=None,
    model: str | None = None,
    since: str | None = None,
    until: str | None = None,
) -> pd.DataFrame:
    """Đọc bảng news_scored; `since` và `until` (ISO UTC) lọc theo khoảng nửa mở [since, until)."""
    p = path or cfg.NEWS_DB
    try:
        with sqlite3.connect(p, timeout=10) as con:
            clauses, args = [], []
            if model:
                clauses.append("model = ?")
                args.append(model)
            if since:
                clauses.append("published_at >= ?")
                args.append(since)
            if until:
                clauses.append("published_at < ?")
                args.append(until)
            q = "SELECT * FROM news_scored" + (" WHERE " + " AND ".join(clauses) if clauses else "")
            df = pd.read_sql_query(q, con, params=tuple(args))
    except (sqlite3.Error, pd.errors.DatabaseError):
        return pd.DataFrame(columns=COLUMNS)
    if not df.empty:
        df["published_at"] = pd.to_datetime(df["published_at"], utc=True, errors="coerce")
        df = df.dropna(subset=["published_at"])
        # Lọc lại bằng pandas UTC để chính xác cả khi chuỗi ISO có múi giờ khác nhau (+00:00 / Z).
        if since:
            since_ts = pd.to_datetime(since, utc=True, errors="coerce")
            if pd.notna(since_ts):
                df = df[df["published_at"] >= since_ts]
        if until:
            until_ts = pd.to_datetime(until, utc=True, errors="coerce")
            if pd.notna(until_ts):
                df = df[df["published_at"] < until_ts]
        df = df.sort_values("published_at").reset_index(drop=True)
    return df


def export_csv(path=None, db_path=None) -> int:
    df = load(db_path)
    out = df.reindex(columns=CSV_COLUMNS) if not df.empty else pd.DataFrame(columns=CSV_COLUMNS)
    if not out.empty:
        out["published_at"] = out["published_at"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    target = path or cfg.NEWS_CSV
    for attempt in range(20):  # Windows: Excel đang mở file thì chờ và thử lại
        try:
            out.to_csv(target, index=False, encoding="utf-8")
            return len(out)
        except PermissionError:
            time.sleep(0.5)
    raise PermissionError(f"Không ghi được {target} (file đang bị khoá)")
