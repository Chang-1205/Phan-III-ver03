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

COLUMNS = ["news_id", "symbol", "published_at", "collected_at", "provider", "source", "headline", "summary", "url",
           "relevance", "language", "label", "p_neg", "p_neu", "p_pos", "score", "model", "scored_at"]
CSV_COLUMNS = ["symbol", "published_at", "headline", "source", "label", "score", "p_pos", "p_neu", "p_neg",
               "model", "relevance", "url", "news_id"]

SCHEMA = """
CREATE TABLE IF NOT EXISTS news_scored (
    news_id TEXT NOT NULL, symbol TEXT NOT NULL, published_at TEXT NOT NULL, collected_at TEXT,
    provider TEXT, source TEXT, headline TEXT, summary TEXT, url TEXT, relevance TEXT, language TEXT,
    label TEXT, p_neg REAL, p_neu REAL, p_pos REAL, score REAL, model TEXT NOT NULL, scored_at TEXT,
    PRIMARY KEY (news_id, symbol, model)
)"""


INDEXES = (
    "CREATE INDEX IF NOT EXISTS idx_news_published ON news_scored (published_at)",
    "CREATE INDEX IF NOT EXISTS idx_news_collected ON news_scored (collected_at)",
    "CREATE INDEX IF NOT EXISTS idx_news_symbol_time ON news_scored (symbol, published_at)",
    "CREATE INDEX IF NOT EXISTS idx_news_model ON news_scored (model, published_at)",
)

TIME_COLUMNS = {"published_at", "collected_at"}


def connect(path=None) -> sqlite3.Connection:
    """Mở SQLite (WAL + busy_timeout), tạo bảng, migrate cột mới và tạo index (tối ưu truy vấn khi dữ liệu tăng)."""
    con = sqlite3.connect(path or cfg.NEWS_DB, timeout=10)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.execute("PRAGMA busy_timeout=10000")
    con.execute(SCHEMA)
    existing_cols = {row[1] for row in con.execute("PRAGMA table_info(news_scored)")}
    if "language" not in existing_cols:
        con.execute("ALTER TABLE news_scored ADD COLUMN language TEXT")
    if "collected_at" not in existing_cols:
        # Không suy diễn ngược từ published_at hay scored_at; bản ghi cũ giữ NULL.
        con.execute("ALTER TABLE news_scored ADD COLUMN collected_at TEXT")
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
    time_col: str = "published_at",
) -> pd.DataFrame:
    """Đọc bảng news_scored; `since` và `until` (ISO UTC) lọc theo khoảng nửa mở [since, until) trên `time_col`."""
    if time_col not in TIME_COLUMNS:
        raise ValueError(f"time_col không hợp lệ: {time_col!r} (chỉ nhận 'published_at' hoặc 'collected_at').")
    p = path or cfg.NEWS_DB
    since_ts = pd.to_datetime(since, utc=True, errors="coerce") if since else None
    until_ts = pd.to_datetime(until, utc=True, errors="coerce") if until else None
    try:
        with sqlite3.connect(p, timeout=10) as con:
            cols = {row[1] for row in con.execute("PRAGMA table_info(news_scored)")}
            if not cols:
                return pd.DataFrame(columns=COLUMNS)
            if time_col not in cols and (since or until):
                return pd.DataFrame(columns=COLUMNS)
            clauses, args = [], []
            if model:
                clauses.append("model = ?")
                args.append(model)
            if since_ts is not None and pd.notna(since_ts):
                # Nới biên ±1 ngày ở SQL để không sót chuỗi ISO có offset (+00:00, +07:00) hoặc dấu cách trước khi lọc chính xác bằng pandas UTC.
                clauses.append(f"{time_col} >= ?")
                args.append((since_ts - pd.Timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ"))
            if until_ts is not None and pd.notna(until_ts):
                clauses.append(f"{time_col} < ?")
                args.append((until_ts + pd.Timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ"))
            q = "SELECT * FROM news_scored" + (" WHERE " + " AND ".join(clauses) if clauses else "")
            df = pd.read_sql_query(q, con, params=tuple(args))
    except (sqlite3.Error, pd.errors.DatabaseError):
        return pd.DataFrame(columns=COLUMNS)
    if not df.empty:
        if "collected_at" not in df.columns:
            df["collected_at"] = pd.NA
        df["published_at"] = pd.to_datetime(df["published_at"], format="ISO8601", utc=True, errors="coerce")
        df["collected_at"] = pd.to_datetime(df["collected_at"], format="ISO8601", utc=True, errors="coerce")
        df = df.dropna(subset=[time_col])
        if since_ts is not None and pd.notna(since_ts):
            df = df[df[time_col] >= since_ts]
        if until_ts is not None and pd.notna(until_ts):
            df = df[df[time_col] < until_ts]
        df = df.sort_values(time_col).reset_index(drop=True)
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
