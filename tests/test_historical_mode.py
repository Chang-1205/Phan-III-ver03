"""Kiểm thử chế độ Historical, lọc khoảng ngày VN->UTC, lọc nguồn Live và chống trộn Replay."""

from __future__ import annotations

from datetime import date
import sqlite3

import pandas as pd
import pytest

from modules import ui
from modules.data_pipeline import config as acfg
from modules.sentiment import config as ncfg
from modules.sentiment import price_link as pl
from modules.sentiment import storage


def _seed_prices(db_path, rows):
    with sqlite3.connect(db_path) as con:
        con.execute(
            "CREATE TABLE IF NOT EXISTS agg_prices ("
            "symbol TEXT, timestamp TEXT, price REAL, volume INTEGER, "
            "open REAL, high REAL, low REAL, trade_count INTEGER, "
            "data_source TEXT, run_id TEXT, run_count INTEGER)"
        )
        con.executemany(
            "INSERT INTO agg_prices VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            rows,
        )
        con.commit()


def _seed_news(db_path, rows):
    storage.upsert(rows, path=db_path)


def test_vn_date_range_to_utc_single_and_multi_day():
    # Ngày 21/12/2026 giờ VN = [2026-12-20 17:00:00Z, 2026-12-21 17:00:00Z)
    start_utc, end_utc = ui.vn_date_range_to_utc(date(2026, 12, 21), date(2026, 12, 21))
    assert ui.iso_utc(start_utc) == "2026-12-20T17:00:00Z"
    assert ui.iso_utc(end_utc) == "2026-12-21T17:00:00Z"

    # Khoảng nhiều ngày qua mốc cuối tháng/năm
    start_utc, end_utc = ui.vn_date_range_to_utc(date(2026, 12, 31), date(2027, 1, 2))
    assert ui.iso_utc(start_utc) == "2026-12-30T17:00:00Z"
    assert ui.iso_utc(end_utc) == "2027-01-02T17:00:00Z"


def test_vn_date_range_to_utc_rejects_inverted_range():
    with pytest.raises(ValueError, match="không được lớn hơn"):
        ui.vn_date_range_to_utc(date(2026, 12, 22), date(2026, 12, 21))


def test_storage_load_filters_half_open_utc_range(tmp_path):
    db = tmp_path / "news.db"
    base = {
        "symbol": "AAPL",
        "provider": "alpaca",
        "source": "benzinga",
        "headline": "Apple news",
        "summary": "Apple summary",
        "url": "https://example.com",
        "relevance": "headline",
        "language": "en",
        "label": "positive",
        "p_neg": 0.1,
        "p_neu": 0.2,
        "p_pos": 0.7,
        "score": 0.6,
        "model": "finbert",
    }
    _seed_news(
        db,
        [
            {**base, "news_id": "before", "published_at": "2026-12-20T16:59:59Z"},
            {**base, "news_id": "start", "published_at": "2026-12-20T17:00:00Z"},
            {**base, "news_id": "mid_offset", "published_at": "2026-12-21T12:00:00+00:00"},
            {**base, "news_id": "end_excl", "published_at": "2026-12-21T17:00:00Z"},
            {**base, "news_id": "other_model", "published_at": "2026-12-21T01:00:00Z", "model": "lexicon"},
        ],
    )

    df = storage.load(
        db,
        model="finbert",
        since="2026-12-20T17:00:00Z",
        until="2026-12-21T17:00:00Z",
    )
    assert list(df["news_id"]) == ["start", "mid_offset"]


def test_price_link_load_prices_excludes_replay_and_legacy_sqlite(tmp_path, monkeypatch):
    db = tmp_path / "pipeline.db"
    _seed_prices(
        db,
        [
            ("AAPL", "2026-12-21T15:00:00Z", 100.0, 10, 99.0, 101.0, 99.0, 2, "live", "r1", 1),
            ("MSFT", "2026-12-21T15:00:00Z", 200.0, 10, 199.0, 201.0, 199.0, 2, " Live ", "r1", 1),
            ("AAPL", "2026-12-21T15:01:00Z", 999.0, 10, 998.0, 1000.0, 998.0, 2, "replay", "r-rep", 1),
            ("AAPL", "2026-12-21T15:02:00Z", 888.0, 10, 887.0, 889.0, 887.0, 2, "legacy", "leg", 1),
            ("AAPL", "2026-12-21T15:03:00Z", 777.0, 10, 776.0, 778.0, 776.0, 2, None, "null", 1),
        ],
    )
    monkeypatch.setattr(ncfg, "PRICES_DB", db)

    df = pl.load_prices()
    assert len(df) == 2
    assert set(df["price"]) == {100.0, 200.0}

    # Lọc thêm khoảng thời gian UTC
    df_range = pl.load_prices(since="2026-12-21T15:00:00Z", until="2026-12-21T15:01:00Z")
    assert len(df_range) == 2


def test_price_link_load_prices_csv_rejects_replay_and_missing_source(tmp_path):
    csv_mixed = tmp_path / "mixed.csv"
    csv_mixed.write_text(
        "symbol,timestamp,price,volume,data_source\n"
        "AAPL,2026-12-21T15:00:00Z,101.0,5,live\n"
        "AAPL,2026-12-21T15:01:00Z,500.0,5,replay\n"
        "AAPL,2026-12-21T15:02:00Z,400.0,5,legacy\n",
        encoding="utf-8",
    )
    df = pl.load_prices(csv_mixed)
    assert len(df) == 1 and df.iloc[0]["price"] == 101.0

    csv_no_source = tmp_path / "no_source.csv"
    csv_no_source.write_text(
        "symbol,timestamp,price,volume\n"
        "AAPL,2026-12-21T15:00:00Z,101.0,5\n",
        encoding="utf-8",
    )
    assert pl.load_prices(csv_no_source).empty


def test_price_link_sqlite_missing_data_source_returns_empty(tmp_path, monkeypatch):
    db = tmp_path / "legacy.db"
    with sqlite3.connect(db) as con:
        con.execute("CREATE TABLE agg_prices (symbol TEXT, timestamp TEXT, price REAL, volume INTEGER)")
        con.execute("INSERT INTO agg_prices VALUES ('AAPL', '2026-12-21T15:00:00Z', 100.0, 1)")
    monkeypatch.setattr(ncfg, "PRICES_DB", db)

    assert pl.load_prices().empty


def test_event_study_ignores_replay_rows_when_data_source_present():
    # Tin lúc 15:00:20Z -> base=15:00:00Z, k=1 target=ceil(15:01:20Z)=15:02:00Z, k=3 target=ceil(15:03:20Z)=15:04:00Z
    prices = pd.DataFrame(
        [
            {"symbol": "AAPL", "timestamp": "2026-12-21T15:00:00Z", "price": 100.0, "volume": 1, "data_source": "live"},
            {"symbol": "MSFT", "timestamp": "2026-12-21T15:00:00Z", "price": 100.0, "volume": 1, "data_source": "live"},
            {"symbol": "AAPL", "timestamp": "2026-12-21T15:02:00Z", "price": 101.0, "volume": 1, "data_source": "live"},
            {"symbol": "MSFT", "timestamp": "2026-12-21T15:02:00Z", "price": 100.0, "volume": 1, "data_source": "live"},
            # Dòng Replay lệch mạnh ở mốc 15:04 phải bị bỏ qua hoàn toàn.
            {"symbol": "AAPL", "timestamp": "2026-12-21T15:04:00Z", "price": 999.0, "volume": 1, "data_source": "replay"},
            {"symbol": "MSFT", "timestamp": "2026-12-21T15:04:00Z", "price": 100.0, "volume": 1, "data_source": "live"},
        ]
    )
    news = pd.DataFrame(
        [
            {
                "news_id": "n1",
                "symbol": "AAPL",
                "published_at": "2026-12-21T15:00:20Z",
                "label": "positive",
                "score": 0.8,
            }
        ]
    )

    ev = pl.event_study(news, prices, horizons=(1, 3), baseline="floor")
    assert list(ev["k"]) == [1]
    assert ev.iloc[0]["excess"] == pytest.approx(1.0)


def test_ui_historical_mode_filters_prices_news_and_recalculates_event_study(tmp_path, monkeypatch):
    stock_db = tmp_path / "pipeline.db"
    news_db = tmp_path / "news.db"

    _seed_prices(
        stock_db,
        [
            # Ngày 21/12/2026 VN (tin 15:00:10Z -> base=15:00:00Z, k=1 target=15:02:00Z)
            ("AAPL", "2026-12-21T15:00:00Z", 100.0, 10, 100.0, 100.0, 100.0, 1, "live", "r1", 1),
            ("MSFT", "2026-12-21T15:00:00Z", 100.0, 10, 100.0, 100.0, 100.0, 1, "live", "r1", 1),
            ("AAPL", "2026-12-21T15:02:00Z", 102.0, 10, 102.0, 102.0, 102.0, 1, "live", "r1", 1),
            ("MSFT", "2026-12-21T15:02:00Z", 100.0, 10, 100.0, 100.0, 100.0, 1, "live", "r1", 1),
            # Replay cùng ngày phải bị loại
            ("AAPL", "2026-12-21T15:03:00Z", 500.0, 10, 500.0, 500.0, 500.0, 1, "replay", "rep", 1),
            # Ngày 22/12/2026 VN (tin 15:00:10Z -> base=15:00:00Z, k=1 target=15:02:00Z)
            ("AAPL", "2026-12-22T15:00:00Z", 100.0, 10, 100.0, 100.0, 100.0, 1, "live", "r2", 1),
            ("MSFT", "2026-12-22T15:00:00Z", 100.0, 10, 100.0, 100.0, 100.0, 1, "live", "r2", 1),
            ("AAPL", "2026-12-22T15:02:00Z", 97.0, 10, 97.0, 97.0, 97.0, 1, "live", "r2", 1),
            ("MSFT", "2026-12-22T15:02:00Z", 100.0, 10, 100.0, 100.0, 100.0, 1, "live", "r2", 1),
        ],
    )
    _seed_news(
        news_db,
        [
            {
                "news_id": "d21_rel", "symbol": "AAPL", "published_at": "2026-12-21T15:00:10Z",
                "provider": "alpaca", "source": "benzinga", "headline": "Apple rises", "summary": "",
                "url": "", "relevance": "headline", "language": "en", "label": "positive",
                "p_neg": 0.05, "p_neu": 0.15, "p_pos": 0.8, "score": 0.75, "model": "finbert",
            },
            {
                "news_id": "d21_tag", "symbol": "AAPL", "published_at": "2026-12-21T15:00:15Z",
                "provider": "alpaca", "source": "benzinga", "headline": "Tech wrap", "summary": "",
                "url": "", "relevance": "tag", "language": "en", "label": "neutral",
                "p_neg": 0.1, "p_neu": 0.8, "p_pos": 0.1, "score": 0.0, "model": "finbert",
            },
            {
                "news_id": "d21_demo", "symbol": "AAPL", "published_at": "2026-12-21T15:00:20Z",
                "provider": "demo", "source": "demo", "headline": "Demo news", "summary": "",
                "url": "", "relevance": "headline", "language": "en", "label": "negative",
                "p_neg": 0.9, "p_neu": 0.05, "p_pos": 0.05, "score": -0.85, "model": "finbert",
            },
            {
                "news_id": "d22_rel", "symbol": "AAPL", "published_at": "2026-12-22T15:00:10Z",
                "provider": "alpaca", "source": "benzinga", "headline": "Apple falls", "summary": "",
                "url": "", "relevance": "headline", "language": "en", "label": "negative",
                "p_neg": 0.85, "p_neu": 0.1, "p_pos": 0.05, "score": -0.8, "model": "finbert",
            },
        ],
    )

    monkeypatch.setattr(acfg, "SQLITE_PATH", stock_db)
    monkeypatch.setattr(ncfg, "NEWS_DB", news_db)
    monkeypatch.setattr(ui, "symbols", lambda: ["AAPL", "MSFT"])

    # Ngày 21/12/2026 (VN)
    monkeypatch.setattr(
        ui.st,
        "session_state",
        {
            "view_mode": "Historical",
            "hist_start": date(2026, 12, 21),
            "hist_end": date(2026, 12, 21),
        },
    )
    prices_21 = ui.load_prices()
    rel_21, tag_21 = ui.load_news()
    assert len(prices_21) == 4
    assert (prices_21["data_source"].str.lower() == "live").all()
    assert list(rel_21["news_id"]) == ["d21_rel"]
    assert list(tag_21["news_id"]) == ["d21_tag"]
    ev_21 = pl.event_study(rel_21, prices_21, horizons=(1,), baseline="floor")
    assert len(ev_21) == 1 and ev_21.iloc[0]["excess"] == pytest.approx(2.0)

    # Ngày 22/12/2026 (VN)
    monkeypatch.setattr(
        ui.st,
        "session_state",
        {
            "view_mode": "Historical",
            "hist_start": date(2026, 12, 22),
            "hist_end": date(2026, 12, 22),
        },
    )
    prices_22 = ui.load_prices()
    rel_22, tag_22 = ui.load_news()
    assert len(prices_22) == 4
    assert list(rel_22["news_id"]) == ["d22_rel"]
    assert tag_22.empty
    ev_22 = pl.event_study(rel_22, prices_22, horizons=(1,), baseline="floor")
    assert len(ev_22) == 1 and ev_22.iloc[0]["excess"] == pytest.approx(-3.0)

    # Kiểm tra ui.live không dùng st.fragment(run_every=...) khi ở Historical
    called = []
    monkeypatch.setattr(ui.st, "fragment", lambda **kw: (_ for _ in ()).throw(AssertionError("không được gọi fragment")))
    ui.live(lambda: called.append(True))
    assert called == [True]


def test_exact_utc_boundary_with_offset_iso_strings(tmp_path, monkeypatch):
    # SQLite so sánh chuỗi ASCII: '+00:00' < 'Z' và ' ' < 'T', nên biên phải không bị rơi.
    news_db = tmp_path / "news.db"
    stock_db = tmp_path / "pipeline.db"
    base = {
        "symbol": "AAPL", "provider": "alpaca", "source": "benzinga", "headline": "Offset test",
        "summary": "", "url": "", "relevance": "headline", "language": "en", "label": "positive",
        "p_neg": 0.1, "p_neu": 0.1, "p_pos": 0.8, "score": 0.7, "model": "finbert",
    }
    _seed_news(
        news_db,
        [
            {**base, "news_id": "exact_plus00", "published_at": "2026-12-20T17:00:00+00:00"},
            {**base, "news_id": "vn_midnight", "published_at": "2026-12-21T00:00:00+07:00"},
            {**base, "news_id": "end_excl_plus00", "published_at": "2026-12-21T17:00:00+00:00"},
        ],
    )
    df_news = storage.load(
        news_db, model="finbert",
        since="2026-12-20T17:00:00Z", until="2026-12-21T17:00:00Z",
    )
    assert list(df_news["news_id"]) == ["exact_plus00", "vn_midnight"]

    _seed_prices(
        stock_db,
        [
            ("AAPL", "2026-12-20T17:00:00+00:00", 101.0, 5, 101.0, 101.0, 101.0, 1, "live", "r1", 1),
            ("AAPL", "2026-12-21 00:05:00+07:00", 102.0, 5, 102.0, 102.0, 102.0, 1, "live", "r1", 1),
            ("AAPL", "2026-12-21T17:00:00+00:00", 103.0, 5, 103.0, 103.0, 103.0, 1, "live", "r1", 1),
        ],
    )
    monkeypatch.setattr(acfg, "SQLITE_PATH", stock_db)
    monkeypatch.setattr(ui, "symbols", lambda: ["AAPL"])
    prices = ui.load_prices("2026-12-20T17:00:00Z", "2026-12-21T17:00:00Z", use_mode=False)
    assert list(prices["price"]) == [101.0, 102.0]


def test_collected_at_migration_preserves_null_and_filters_reliably(tmp_path):
    db = tmp_path / "legacy_news.db"
    # Tạo schema cũ chưa có collected_at và language.
    with sqlite3.connect(db) as con:
        con.execute(
            "CREATE TABLE news_scored ("
            "news_id TEXT NOT NULL, symbol TEXT NOT NULL, published_at TEXT NOT NULL, "
            "provider TEXT, source TEXT, headline TEXT, summary TEXT, url TEXT, relevance TEXT, "
            "label TEXT, p_neg REAL, p_neu REAL, p_pos REAL, score REAL, model TEXT NOT NULL, scored_at TEXT, "
            "PRIMARY KEY (news_id, symbol, model))"
        )
        con.execute(
            "INSERT INTO news_scored VALUES "
            "('old1','AAPL','2026-12-20T10:00:00Z','alpaca','benzinga','Old news','','','headline',"
            "'neutral',0.1,0.8,0.1,0.0,'finbert','2026-12-20T10:05:00Z')"
        )
        con.commit()

    # Upsert tin mới có collected_at; migration phải giữ NULL cho old1.
    storage.upsert(
        [
            {
                "news_id": "new1", "symbol": "AAPL",
                "published_at": "2026-12-20T12:00:00Z",
                "collected_at": "2026-12-21T08:00:00Z",
                "provider": "alpaca", "source": "benzinga", "headline": "New news",
                "summary": "", "url": "", "relevance": "headline", "language": "en",
                "label": "positive", "p_neg": 0.05, "p_neu": 0.15, "p_pos": 0.8,
                "score": 0.75, "model": "finbert",
            }
        ],
        path=db,
    )
    all_rows = storage.load(db)
    old_row = all_rows[all_rows["news_id"] == "old1"].iloc[0]
    new_row = all_rows[all_rows["news_id"] == "new1"].iloc[0]
    assert pd.isna(old_row["collected_at"])
    assert ui.iso_utc(new_row["collected_at"]) == "2026-12-21T08:00:00Z"

    by_collected = storage.load(
        db, since="2026-12-21T00:00:00Z", until="2026-12-22T00:00:00Z", time_col="collected_at"
    )
    assert list(by_collected["news_id"]) == ["new1"]

    with pytest.raises(ValueError, match="time_col"):
        storage.load(db, time_col="scored_at")


def test_price_link_load_prices_handles_minimal_sqlite_schema_with_data_source(tmp_path, monkeypatch):
    db = tmp_path / "minimal.db"
    with sqlite3.connect(db) as con:
        con.execute(
            "CREATE TABLE agg_prices (symbol TEXT, timestamp TEXT, price REAL, volume INTEGER, data_source TEXT)"
        )
        con.execute("INSERT INTO agg_prices VALUES ('AAPL','2026-12-21T15:00:00Z',150.0,10,'live')")
        con.execute("INSERT INTO agg_prices VALUES ('AAPL','2026-12-21T15:01:00Z',999.0,10,'replay')")
    monkeypatch.setattr(ncfg, "PRICES_DB", db)

    df = pl.load_prices()
    assert len(df) == 1 and df.iloc[0]["price"] == 150.0


def test_event_study_single_symbol_config_uses_raw_return(monkeypatch):
    monkeypatch.setattr(ncfg, "SYMBOLS", ["AAPL"])
    prices = pd.DataFrame(
        [
            {"symbol": "AAPL", "timestamp": "2026-12-21T15:00:00Z", "price": 100.0, "volume": 1, "data_source": "live"},
            {"symbol": "AAPL", "timestamp": "2026-12-21T15:02:00Z", "price": 103.0, "volume": 1, "data_source": "live"},
        ]
    )
    news = pd.DataFrame(
        [{"news_id": "n1", "symbol": "AAPL", "published_at": "2026-12-21T15:00:10Z", "label": "positive", "score": 0.9}]
    )
    ev = pl.event_study(news, prices, horizons=(1,), baseline="floor")
    assert len(ev) == 1 and ev.iloc[0]["peer_ret"] == 0.0 and ev.iloc[0]["excess"] == pytest.approx(3.0)


def test_ui_selected_date_range_handles_none_and_slug(monkeypatch):
    monkeypatch.setattr(ui.st, "session_state", {"view_mode": "Historical", "hist_start": None, "hist_end": date(2026, 12, 21)})
    assert ui.selected_date_range() is None
    assert ui.range_slug() == ""

    monkeypatch.setattr(
        ui.st, "session_state",
        {"view_mode": "Historical", "hist_start": date(2026, 12, 20), "hist_end": date(2026, 12, 21)},
    )
    assert ui.range_slug() == "20261220_20261221"


def test_parse_time_hms_and_vietnamese_mode_label(monkeypatch):
    from datetime import time

    assert ui.parse_time_hms("21:30:05") == time(21, 30, 5)
    assert ui.parse_time_hms("04:00") == time(4, 0, 0)
    assert ui.parse_time_hms("25:00:00") is None
    assert ui.parse_time_hms("abc") is None

    monkeypatch.setattr(ui.st, "session_state", {"view_mode": "Lịch sử"})
    assert ui.is_historical() is True
    monkeypatch.setattr(ui.st, "session_state", {"view_mode": "Trực tiếp"})
    assert ui.is_historical() is False


def test_vn_datetime_range_to_utc_includes_end_second():
    from datetime import time

    start_utc, end_utc = ui.vn_datetime_range_to_utc(
        date(2026, 12, 21), time(21, 30, 0),
        date(2026, 12, 22), time(4, 0, 59),
    )
    assert ui.iso_utc(start_utc) == "2026-12-21T14:30:00Z"
    assert ui.iso_utc(end_utc) == "2026-12-21T21:01:00Z"

    with pytest.raises(ValueError, match="không được sau"):
        ui.vn_datetime_range_to_utc(
            date(2026, 12, 22), time(10, 0, 0),
            date(2026, 12, 22), time(9, 59, 59),
        )


def test_filter_time_of_day_supports_daytime_and_overnight_us_session():
    from datetime import time

    # Các mốc giờ VN: 03:30, 10:00, 21:29:59, 21:30:00, 04:00:00, 04:00:01
    stamps = pd.Series(
        pd.to_datetime(
            [
                "2026-12-21T20:30:00Z",  # 03:30 VN (22/12) -> trong phiên Mỹ
                "2026-12-22T03:00:00Z",  # 10:00 VN (22/12) -> ngoài phiên Mỹ
                "2026-12-22T14:29:59Z",  # 21:29:59 VN -> ngoài phiên Mỹ
                "2026-12-22T14:30:00Z",  # 21:30:00 VN -> trong phiên Mỹ
                "2026-12-22T21:00:00Z",  # 04:00:00 VN -> trong phiên Mỹ
                "2026-12-22T21:00:01Z",  # 04:00:01 VN -> ngoài phiên Mỹ
            ],
            utc=True,
        )
    )
    us_mask = ui.filter_time_of_day(stamps, time(21, 30, 0), time(4, 0, 0))
    assert list(us_mask) == [True, False, False, True, True, False]

    day_mask = ui.filter_time_of_day(stamps, time(9, 0, 0), time(12, 0, 0))
    assert list(day_mask) == [False, True, False, False, False, False]


def test_ui_historical_time_and_datetime_modes_filter_prices_and_news(tmp_path, monkeypatch):
    stock_db = tmp_path / "pipeline.db"
    news_db = tmp_path / "news.db"
    _seed_prices(
        stock_db,
        [
            # 22/12 03:00 VN (trong khung đêm 21:30-04:00)
            ("NVDA", "2026-12-21T20:00:00Z", 120.0, 5, 119.0, 121.0, 119.0, 2, "live", "r1", 1),
            # 22/12 12:00 VN (ngoài khung đêm)
            ("NVDA", "2026-12-22T05:00:00Z", 125.0, 5, 124.0, 126.0, 124.0, 2, "live", "r1", 1),
        ],
    )
    _seed_news(
        news_db,
        [
            {
                "news_id": "night_news", "symbol": "NVDA", "published_at": "2026-12-21T20:15:00Z",
                "provider": "alpaca", "source": "benzinga", "headline": "Night update", "summary": "",
                "url": "", "relevance": "headline", "language": "en", "label": "positive",
                "p_neg": 0.05, "p_neu": 0.15, "p_pos": 0.8, "score": 0.75, "model": "finbert",
            },
            {
                "news_id": "noon_news", "symbol": "NVDA", "published_at": "2026-12-22T05:15:00Z",
                "provider": "alpaca", "source": "benzinga", "headline": "Noon update", "summary": "",
                "url": "", "relevance": "headline", "language": "en", "label": "negative",
                "p_neg": 0.8, "p_neu": 0.15, "p_pos": 0.05, "score": -0.75, "model": "finbert",
            },
        ],
    )
    monkeypatch.setattr(acfg, "SQLITE_PATH", stock_db)
    monkeypatch.setattr(ncfg, "NEWS_DB", news_db)
    monkeypatch.setattr(ui, "symbols", lambda: ["NVDA"])

    # Lọc chỉ theo khung giờ qua đêm (21:30:00 - 04:00:00)
    monkeypatch.setattr(
        ui.st,
        "session_state",
        {
            "view_mode": "Lịch sử",
            "hist_filter_mode": "time",
            "hist_time_start": "21:30:00",
            "hist_time_end": "04:00:00",
        },
    )
    assert list(ui.load_prices()["price"]) == [120.0]
    rel, _ = ui.load_news()
    assert list(rel["news_id"]) == ["night_news"]
    assert "qua đêm" in ui.range_label()

    # Lọc cả ngày + giờ:phút:giây
    monkeypatch.setattr(
        ui.st,
        "session_state",
        {
            "view_mode": "Lịch sử",
            "hist_filter_mode": "datetime",
            "hist_start": date(2026, 12, 22),
            "hist_time_start": "11:00:00",
            "hist_end": date(2026, 12, 22),
            "hist_time_end": "13:00:00",
        },
    )
    assert list(ui.load_prices()["price"]) == [125.0]
    rel2, _ = ui.load_news()
    assert list(rel2["news_id"]) == ["noon_news"]
    assert ui.range_slug() == "20261222_110000_20261222_130000"


def test_symbol_summary_accepts_explicit_symbols():
    prices = pd.DataFrame(
        [
            {"symbol": "NVDA", "timestamp": "2026-12-22T15:00:00Z", "price": 100.0, "volume": 10, "data_source": "live"},
            {"symbol": "NVDA", "timestamp": "2026-12-22T15:01:00Z", "price": 105.0, "volume": 12, "data_source": "live"},
        ]
    )
    news = pd.DataFrame(
        [
            {"news_id": "n1", "symbol": "NVDA", "published_at": "2026-12-22T15:00:10Z", "label": "positive", "score": 0.8},
        ]
    )
    df = pl.symbol_summary(news, prices, symbols=["NVDA", "AMZN"])
    assert list(df["symbol"]) == ["NVDA", "AMZN"]
    assert df.iloc[0]["doi_gia_%"] == pytest.approx(5.0)
    assert pd.isna(df.iloc[1]["doi_gia_%"])


def test_symbol_summary_handles_sparse_non_aligned_timestamps():
    # AAPL không có giao dịch ở phút cuối (15:03), MSFT không có giao dịch ở phút đầu (15:00).
    prices = pd.DataFrame(
        [
            {"symbol": "AAPL", "timestamp": "2026-12-22T15:00:00Z", "price": 100.0, "volume": 10, "data_source": "live"},
            {"symbol": "AAPL", "timestamp": "2026-12-22T15:02:00Z", "price": 104.0, "volume": 10, "data_source": "live"},
            {"symbol": "MSFT", "timestamp": "2026-12-22T15:01:00Z", "price": 200.0, "volume": 10, "data_source": "live"},
            {"symbol": "MSFT", "timestamp": "2026-12-22T15:03:00Z", "price": 204.0, "volume": 10, "data_source": "live"},
            {"symbol": "NVDA", "timestamp": "2026-12-22T15:02:00Z", "price": 50.0, "volume": 10, "data_source": "live"},
        ]
    )
    news = pd.DataFrame(
        [
            {"news_id": "n1", "symbol": "AAPL", "published_at": "2026-12-22T15:00:10Z", "label": "positive", "score": 0.8},
            {"news_id": "n2", "symbol": "MSFT", "published_at": "2026-12-22T15:01:10Z", "label": "negative", "score": -0.6},
        ]
    )
    df = pl.symbol_summary(news, prices, symbols=["AAPL", "MSFT", "NVDA"]).set_index("symbol")
    assert df.loc["AAPL", "doi_gia_%"] == pytest.approx(4.0)
    assert df.loc["MSFT", "doi_gia_%"] == pytest.approx(2.0)
    assert df.loc["AAPL", "doi_gia_dieu_chinh_nhom_%"] == pytest.approx(2.0)
    assert df.loc["MSFT", "doi_gia_dieu_chinh_nhom_%"] == pytest.approx(-2.0)
    assert pd.isna(df.loc["NVDA", "doi_gia_%"])

