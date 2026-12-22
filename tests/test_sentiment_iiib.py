import json
import sqlite3
from datetime import datetime, timezone

import numpy as np
import pandas as pd
import pytest

from modules.sentiment import (
    config as cfg,
    news_sources,
    price_link as pl,
    storage,
)
from modules.sentiment.dashboard_settings import (
    load_dashboard_settings,
    save_dashboard_settings,
)
from modules.sentiment.news_collector import unseen_symbol_links
from modules.sentiment.pipeline import process_articles
from modules.sentiment.preprocess import (
    clean_text,
    dedupe,
    preprocess,
    relevance,
)
from modules.sentiment.sentiment import (
    FinBertAnalyzer,
    LexiconAnalyzer,
    detect_language,
)


@pytest.fixture(autouse=True)
def use_report_window_for_time_series_tests(monkeypatch):
    monkeypatch.setattr(cfg, "WINDOW_SECONDS", 60)
    monkeypatch.setattr(pl, "W", 60)


def art(
    i,
    headline,
    sym="AAPL",
    t="2026-12-15T16:15:40Z",
    summary="",
    syms=None,
):
    return {
        "id": f"x:{i}",
        "provider": "t",
        "source": "t",
        "published_at": t,
        "headline": headline,
        "summary": summary,
        "url": "",
        "symbols": syms or [sym],
        "author": "",
    }


# ------------------------------------------------------------------
# Tiền xử lý và lọc tin tức
# ------------------------------------------------------------------

def test_clean_text_html_url_quotes():
    text = clean_text(
        "<p>Apple &amp; friends ’ rally https://x.com/a read more here</p>"
    )

    assert text == "Apple & friends ' rally"


def test_dedupe_near_duplicates():
    articles = [
        art(1, "Apple shares surge after record sales"),
        art(2, "Apple shares surge after record sales!"),
        art(3, "Tesla recalls vehicles"),
    ]

    assert len(dedupe(articles)) == 2


def test_relevance_and_roundup_filter():
    assert relevance(
        "Apple beats estimates",
        "",
        "AAPL",
    ) == "headline"

    assert relevance(
        "Stocks to watch",
        "Tesla and others",
        "TSLA",
    ) == "summary"

    rows = preprocess(
        [
            art(
                1,
                "Ten stocks to watch today",
                syms=["AAPL", "MSFT", "NVDA", "TSLA", "AMZN"],
            )
        ]
    )

    # Bản tin tổng hợp gắn nhiều mã nhưng không nhắc tên công ty
    # bị loại để hạn chế gán nhầm tin cho cổ phiếu.
    assert rows == []


# ------------------------------------------------------------------
# Cấu hình dashboard
# ------------------------------------------------------------------

def test_dashboard_settings_save_and_reload_all_preferences(tmp_path):
    settings_path = tmp_path / "dashboard_settings.json"

    settings = load_dashboard_settings(
        settings_path,
        ["AAPL", "MSFT"],
    )

    settings.update(
        {
            "auto_refresh": False,
            "refresh_interval_s": 30,
            "model": "lexicon",
            "symbols": ["MSFT"],
            "half_life_minutes": 45,
        }
    )

    save_dashboard_settings(
        settings,
        settings_path,
    )

    assert (
        load_dashboard_settings(
            settings_path,
            ["AAPL", "MSFT"],
        )
        == settings
    )


def test_dashboard_settings_reject_invalid_refresh_interval(tmp_path):
    settings_path = tmp_path / "dashboard_settings.json"

    settings = load_dashboard_settings(
        settings_path,
        ["AAPL"],
    )

    settings["refresh_interval_s"] = 4

    with pytest.raises(
        ValueError,
        match="refresh_interval_s",
    ):
        save_dashboard_settings(
            settings,
            settings_path,
        )


def test_dashboard_settings_migrates_old_relevance_preference(tmp_path):
    settings_path = tmp_path / "dashboard_settings.json"

    settings_path.write_text(
        json.dumps(
            {
                "auto_refresh": True,
                "refresh_interval_s": 15,
                "model": "finbert",
                "symbols": ["AAPL"],
                "min_relevance": "headline",
                "half_life_minutes": 30,
            }
        ),
        encoding="utf-8",
    )

    settings = load_dashboard_settings(
        settings_path,
        ["AAPL"],
    )

    assert "min_relevance" not in settings


# ------------------------------------------------------------------
# Mô hình phân tích cảm xúc và nhận diện ngôn ngữ
# ------------------------------------------------------------------

def test_lexicon_polarity_and_negation():
    analyzer = LexiconAnalyzer()

    positive, negative, neutral, negated = analyzer.analyze(
        [
            "Stock surges on record profit",
            "Shares plunge after fraud probe",
            "Company holds annual meeting",
            "Company does not miss estimates",
        ]
    )

    assert positive["label"] == "positive"
    assert negative["label"] == "negative"
    assert neutral["label"] == "neutral"
    assert negated["label"] == "positive"

    assert (
        abs(
            positive["p_neg"]
            + positive["p_neu"]
            + positive["p_pos"]
            - 1
        )
        < 1e-3
    )

    assert -1 <= positive["score"] <= 1


def test_vietnamese_input_uses_vietnamese_lexicon():
    assert (
        detect_language(
            "Cổ phiếu tăng mạnh, lợi nhuận vượt kỳ vọng"
        )
        == "vi"
    )

    assert (
        detect_language(
            "Co phieu giam manh sau bao cao thua lo"
        )
        == "vi"
    )

    assert (
        detect_language(
            "Apple shares surge after record sales"
        )
        == "en"
    )

    positive, negative = LexiconAnalyzer().analyze(
        [
            "Cổ phiếu tăng mạnh, lợi nhuận vượt kỳ vọng",
            "Cổ phiếu giảm sâu sau báo cáo thua lỗ",
        ]
    )

    assert (
        positive["label"] == "positive"
        and positive["score"] > 0
    )

    assert (
        negative["label"] == "negative"
        and negative["score"] < 0
    )


def test_finbert_wrapper_with_fake_pipeline():
    fake = lambda texts, batch_size: [
        [
            {"label": "positive", "score": 0.7},
            {"label": "negative", "score": 0.1},
            {"label": "neutral", "score": 0.2},
        ]
        for _ in texts
    ]

    result = FinBertAnalyzer(
        pipe=fake
    ).analyze(["x"])[0]

    assert result["label"] == "positive"
    assert result["score"] == pytest.approx(0.6)
    assert result["model"] == "finbert"


# ------------------------------------------------------------------
# Pipeline xử lý tin và lưu trữ
# ------------------------------------------------------------------

def test_process_and_storage_idempotent(tmp_path):
    db = tmp_path / "n.db"

    articles = [
        art(
            1,
            "Apple shares surge, beats estimates",
        ),
        art(
            2,
            "Tesla recalls cars amid probe",
            sym="TSLA",
        ),
    ]

    process_articles(
        articles,
        LexiconAnalyzer(),
        db_path=db,
    )

    # Chạy lại không sinh dòng trùng.
    process_articles(
        articles,
        LexiconAnalyzer(),
        db_path=db,
    )

    df = storage.load(db)

    assert len(df) == 2
    assert set(df["label"]) == {"positive", "negative"}


# ------------------------------------------------------------------
# Dữ liệu giá và tin mẫu phục vụ kiểm thử
# ------------------------------------------------------------------

def make_prices():
    timestamps = pd.date_range(
        "2026-12-15T16:01:00Z",
        periods=10,
        freq="60s",
    )

    rows = []

    for symbol, step in {
        "AAPL": 1.0,
        "MSFT": 0.0,
        "NVDA": 0.0,
        "TSLA": 0.0,
        "AMZN": 0.0,
    }.items():
        for i, timestamp in enumerate(timestamps):
            rows.append(
                {
                    "symbol": symbol,
                    "timestamp": timestamp,
                    "price": 100 + step * i,
                    "volume": 1,
                }
            )

    return pd.DataFrame(rows)


def make_news(score, label):
    return pd.DataFrame(
        [
            {
                "news_id": "n1",
                "symbol": "AAPL",
                "published_at": pd.Timestamp(
                    "2026-12-15T16:03:30Z"
                ),
                "label": label,
                "score": score,
                "provider": "t",
                "model": "lexicon",
            }
        ]
    )


# ------------------------------------------------------------------
# Đọc dữ liệu giá
# ------------------------------------------------------------------

def test_price_loader_reports_missing_contract_columns(tmp_path):
    path = tmp_path / "prices.csv"

    path.write_text(
        "symbol,price\nAAPL,100\n",
        encoding="utf-8",
    )

    with pytest.raises(
        ValueError,
        match="thiếu cột bắt buộc",
    ):
        pl.load_prices(path)


def test_price_loader_prefers_sqlite_over_csv(
    tmp_path,
    monkeypatch,
):
    db_path = tmp_path / "pipeline.db"
    csv_path = tmp_path / "processed_prices.csv"

    with sqlite3.connect(db_path) as con:
        con.execute(
            "CREATE TABLE agg_prices ("
            "symbol TEXT, timestamp TEXT, price REAL, "
            "volume INTEGER, data_source TEXT, "
            "run_id TEXT, trade_count INTEGER)"
        )

        con.execute(
            "INSERT INTO agg_prices VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                "AAPL",
                "2026-12-15T16:01:00Z",
                123.0,
                10,
                "live",
                "run-db",
                2,
            ),
        )

    csv_path.write_text(
        "symbol,timestamp,price,volume\n"
        "AAPL,2026-12-15T16:01:00Z,999,1\n",
        encoding="utf-8",
    )

    monkeypatch.setattr(cfg, "PRICES_DB", db_path)
    monkeypatch.setattr(cfg, "PRICES_CSV", csv_path)

    prices = pl.load_prices()

    assert prices.iloc[0]["price"] == 123.0
    assert prices.iloc[0]["data_source"] == "live"


def test_price_loader_does_not_fall_back_to_stale_csv_when_sqlite_is_empty(
    tmp_path,
    monkeypatch,
):
    db_path = tmp_path / "pipeline.db"
    csv_path = tmp_path / "processed_prices.csv"

    with sqlite3.connect(db_path) as con:
        con.execute(
            "CREATE TABLE agg_prices ("
            "symbol TEXT, timestamp TEXT, price REAL, "
            "volume INTEGER, data_source TEXT, "
            "run_id TEXT, trade_count INTEGER)"
        )

    csv_path.write_text(
        "symbol,timestamp,price,volume\n"
        "AAPL,2026-12-15T16:01:00Z,999,1\n",
        encoding="utf-8",
    )

    monkeypatch.setattr(cfg, "PRICES_DB", db_path)
    monkeypatch.setattr(cfg, "PRICES_CSV", csv_path)

    prices = pl.load_prices()

    assert prices.empty


# ------------------------------------------------------------------
# Thu thập tin theo mã cổ phiếu
# ------------------------------------------------------------------

def test_news_article_is_republished_for_a_newly_selected_symbol():
    article = {
        "id": "article-1",
        "symbols": ["AAPL", "MSFT"],
    }

    already_sent = {
        ("article-1", "AAPL")
    }

    new_links = unseen_symbol_links(
        article,
        {"AAPL", "MSFT"},
        already_sent,
    )

    assert new_links == {
        ("article-1", "MSFT")
    }

    assert (
        unseen_symbol_links(
            article,
            {"AAPL", "MSFT"},
            already_sent | new_links,
        )
        == set()
    )


# ------------------------------------------------------------------
# Event study: kiểm tra mốc P0, Pk và lợi suất điều chỉnh
# ------------------------------------------------------------------

def test_event_study_excess_return_math():
    ev = pl.event_study(
        make_news(0.9, "positive"),
        make_prices(),
        horizons=(1, 3),
    )

    # Tin đăng lúc 16:03:30.
    # P0 = giá đóng cửa 16:03:00 = 102.
    #
    # k=1:
    # Mục tiêu 16:04:30, nên lấy cửa sổ đóng tại 16:05:00 = 104.
    #
    # k=3:
    # Mục tiêu 16:06:30, nên lấy cửa sổ đóng tại 16:07:00 = 106.
    # Nhóm cổ phiếu so sánh đứng yên.

    r1 = ev[ev["k"] == 1].iloc[0]

    assert r1["ret"] == pytest.approx(
        (104 / 102 - 1) * 100
    )

    assert r1["excess"] == pytest.approx(
        r1["ret"]
    )

    r3 = ev[ev["k"] == 3].iloc[0]

    assert r3["ret"] == pytest.approx(
        (106 / 102 - 1) * 100
    )


def test_event_study_news_exactly_at_window_boundary():
    news = make_news(
        0.9,
        "positive",
    )

    # Tin được công bố đúng tại mốc 16:03:00.
    news["published_at"] = pd.Timestamp(
        "2026-12-15T16:03:00Z"
    )

    ev = pl.event_study(
        news,
        make_prices(),
        horizons=(1,),
        baseline="floor",
    )

    assert len(ev) == 1

    result = ev.iloc[0]

    # P0 = 16:03:00, giá 102.
    # k=1: mục tiêu 16:04:00, giá 103.
    assert result["ret"] == pytest.approx(
        (103 / 102 - 1) * 100
    )


def test_event_study_skips_news_outside_price_range():
    news = make_news(
        0.5,
        "positive",
    )

    news["published_at"] = pd.Timestamp(
        "2026-12-15T10:00:00Z"
    )

    assert pl.event_study(
        news,
        make_prices(),
    ).empty


def test_event_study_skips_when_no_peer_price_is_available():
    prices = make_prices()

    prices = prices[
        prices["symbol"] == "AAPL"
    ]

    # Khi cấu hình vẫn theo dõi nhiều mã nhưng dữ liệu chỉ có một mã,
    # không có nhóm so sánh để tính excess return.
    assert pl.event_study(
        make_news(0.5, "positive"),
        prices,
    ).empty


def test_event_study_baseline_next_uses_only_full_windows_after_news():
    news = make_news(
        0.9,
        "positive",
    )

    ev = pl.event_study(
        news,
        make_prices(),
        horizons=(1,),
        baseline="next",
    )

    result = ev.iloc[0]

    # Tin lúc 16:03:30.
    # P0 = cửa sổ đầy đủ đầu tiên sau tin: 16:05:00, giá 104.
    # k=1: cửa sổ tiếp theo 16:06:00, giá 105.
    assert result["ret"] == pytest.approx(
        (105 / 104 - 1) * 100
    )


def test_event_study_rejects_invalid_baseline():
    with pytest.raises(
        ValueError,
        match="baseline",
    ):
        pl.event_study(
            make_news(0.5, "positive"),
            make_prices(),
            baseline="invalid",
        )


# ------------------------------------------------------------------
# Cảm xúc tích lũy và kiểm tra không rò rỉ thông tin tương lai
# ------------------------------------------------------------------

def test_decayed_sentiment_no_lookahead_and_half_life():
    news = make_news(
        1.0,
        "positive",
    )

    times = pd.DatetimeIndex(
        [
            "2026-12-15T16:03:00Z",
            "2026-12-15T16:04:00Z",
            "2026-12-15T16:34:00Z",
        ]
    )

    values = pl.decayed_sentiment(
        news,
        "AAPL",
        times,
        half_life_min=30,
    )

    assert values[0] == 0.0

    # Hai thời điểm cách nhau 30 phút, điểm cảm xúc giảm một nửa.
    assert values[2] / values[1] == pytest.approx(
        0.5 ** ((30 - 0) / 30),
        rel=0.02,
    )


def test_state_panel_has_no_lookahead():
    prices = make_prices()

    early = make_news(
        1.0,
        "positive",
    )

    late = pd.concat(
        [
            early,
            pd.DataFrame(
                [
                    {
                        "news_id": "n2",
                        "symbol": "AAPL",
                        "published_at": pd.Timestamp(
                            "2026-12-15T16:08:30Z"
                        ),
                        "label": "positive",
                        "score": 1.0,
                        "provider": "t",
                        "model": "lexicon",
                    }
                ]
            ),
        ],
        ignore_index=True,
    )

    panel_early = pl.state_panel(
        early,
        prices,
    )

    panel_late = pl.state_panel(
        late,
        prices,
    )

    cut = pd.Timestamp(
        "2026-12-15T16:08:00Z"
    )

    before_early = panel_early[
        (panel_early.symbol == "AAPL")
        & (panel_early.timestamp <= cut)
    ].reset_index(drop=True)

    before_late = panel_late[
        (panel_late.symbol == "AAPL")
        & (panel_late.timestamp <= cut)
    ].reset_index(drop=True)

    assert (
        before_early["sentiment"].tolist()
        == before_late["sentiment"].tolist()
    )


# ------------------------------------------------------------------
# Tương quan và kiểm định nhị thức
# ------------------------------------------------------------------

def test_correlation_perfect_and_binomial():
    stats = pl.correlation_stats(
        range(20),
        range(20),
        n_perm=500,
    )

    assert stats["spearman"] == pytest.approx(1.0)
    assert stats["p_perm"] < 0.01

    assert pl.binom_two_sided(
        5,
        10,
    ) == pytest.approx(1.0)

    assert pl.binom_two_sided(
        10,
        10,
    ) == pytest.approx(2 / 1024)


# ------------------------------------------------------------------
# Nguồn tin Yahoo và cơ chế fallback
# ------------------------------------------------------------------

def test_yahoo_parser(monkeypatch):
    xml = b"""
    <rss>
      <channel>
        <item>
          <title>Apple rallies</title>
          <link>https://y/a</link>
          <pubDate>Mon, 15 Dec 2026 16:10:00 +0000</pubDate>
          <description>d</description>
        </item>
      </channel>
    </rss>
    """

    class Response:
        content = xml
        status_code = 200
        headers = {}

        def raise_for_status(self):
            pass

    monkeypatch.setattr(
        news_sources.requests,
        "get",
        lambda *args, **kwargs: Response(),
    )

    out = news_sources.fetch_yahoo(["AAPL"])

    assert (
        out[0]["published_at"]
        == "2026-12-15T16:10:00Z"
    )

    assert out[0]["symbols"] == ["AAPL"]


def test_auto_falls_back_to_yahoo_when_alpaca_denied(monkeypatch):
    def deny(*args, **kwargs):
        raise news_sources.SourceUnavailable("403")

    monkeypatch.setattr(
        news_sources,
        "fetch_alpaca",
        deny,
    )

    monkeypatch.setattr(
        news_sources,
        "fetch_yahoo",
        lambda symbols: [
            art(
                1,
                "Apple rallies",
                t="2026-12-15T16:10:00Z",
            )
        ],
    )

    got, provider = news_sources.fetch_news(
        ["AAPL"],
        datetime(2026, 12, 15, tzinfo=timezone.utc),
        datetime(2026, 12, 16, tzinfo=timezone.utc),
        "auto",
    )

    assert provider == "yahoo"
    assert len(got) == 1


def test_source_log_records_denied_alpaca(monkeypatch, tmp_path):
    monkeypatch.setattr(
        cfg,
        "SOURCE_LOG",
        tmp_path / "log.jsonl",
    )

    def deny(*args, **kwargs):
        raise news_sources.SourceUnavailable(
            "403",
            status=403,
        )

    monkeypatch.setattr(
        news_sources,
        "fetch_alpaca",
        deny,
    )

    monkeypatch.setattr(
        news_sources,
        "fetch_yahoo",
        lambda symbols: [
            art(
                1,
                "Apple rallies",
                t="2026-12-15T16:10:00Z",
            )
        ],
    )

    news_sources.fetch_news(
        ["AAPL"],
        datetime(2026, 12, 15, tzinfo=timezone.utc),
        datetime(2026, 12, 16, tzinfo=timezone.utc),
        "auto",
    )

    rows = [
        json.loads(line)
        for line in (
            tmp_path / "log.jsonl"
        ).read_text(encoding="utf-8").splitlines()
    ]

    assert [
        (row["source"], row["ok"], row["status"])
        for row in rows
    ] == [
        ("alpaca", False, 403),
        ("yahoo", True, 200),
    ]


# ------------------------------------------------------------------
# Phân tích theo ngày
# ------------------------------------------------------------------

def test_daily_analysis_assigns_after_close_to_next_session():
    dates = pd.bdate_range(
        "2026-12-07",
        periods=8,
    )

    rows = []

    for symbol in ["AAPL", "MSFT"]:
        for i, date in enumerate(dates):
            rows.append(
                {
                    "symbol": symbol,
                    "date": date.strftime("%Y-%m-%d"),
                    "close": (
                        100
                        + i * (
                            2 if symbol == "AAPL" else 1
                        )
                    ),
                }
            )

    news = pd.DataFrame(
        [
            {
                "news_id": "a",
                "symbol": "AAPL",
                # 17:00 ET, sau giờ đóng cửa 16:00 ET.
                "published_at": pd.Timestamp(
                    "2026-12-09T22:00:00Z"
                ),
                "label": "positive",
                "score": 0.8,
            }
        ]
    )

    aggregated, _ = pl.daily_analysis(
        news,
        pd.DataFrame(rows),
    )

    # Tin sau giờ đóng cửa ngày 9/12 được gán sang phiên kế tiếp.
    assert aggregated.iloc[0]["R"] == pd.Timestamp(
        "2026-12-10"
    )


# ------------------------------------------------------------------
# Trạng thái mô hình và các file trạng thái riêng
# ------------------------------------------------------------------

def test_finbert_and_lexicon_have_separate_status_paths():
    assert cfg.FINBERT_STATUS.name == "finbert_status.json"
    assert cfg.LEXICON_STATUS.name == "lexicon_status.json"
    assert cfg.FINBERT_STATUS != cfg.LEXICON_STATUS


# ------------------------------------------------------------------
# Giới hạn kiểm định: cụm độc lập và số phiên
# ------------------------------------------------------------------

def _ev_frame(
    n_clusters=40,
    per_cluster=3,
    sessions=1,
    seed=3,
):
    rng = np.random.default_rng(seed)

    rows = []

    t0 = pd.Timestamp(
        "2026-12-15 14:30",
        tz="UTC",
    )

    for cluster in range(n_clusters):
        symbol = ["AAPL", "MSFT"][cluster % 2]

        timestamp = (
            t0
            + pd.Timedelta(days=cluster % sessions, minutes=cluster)
        )

        # Một giá trị kết quả dùng chung cho mọi tin trong cụm.
        outcome = float(rng.normal())

        for j in range(per_cluster):
            for k in (1, 3):
                rows.append(
                    {
                        "news_id": f"n{cluster}_{j}",
                        "symbol": symbol,
                        "published_at": (
                            timestamp
                            + pd.Timedelta(seconds=5 * j)
                        ),
                        "label": (
                            "positive"
                            if rng.random() > 0.5
                            else "negative"
                        ),
                        "score": float(rng.normal()),
                        "k": k,
                        "ret": 0.0,
                        "peer_ret": 0.0,
                        "excess": outcome,
                    }
                )

    return pd.DataFrame(rows)


def test_event_study_counts_independent_clusters_not_news():
    ev = _ev_frame(
        n_clusters=40,
        per_cluster=3,
        sessions=1,
    )

    summary = pl.summarize_event_study(ev)

    # 120 tin chỉ đại diện cho 40 cụm quan sát độc lập.
    assert (summary["n"] == 120).all()
    assert (summary["n_clusters"] == 40).all()

    assert (summary["n_sessions"] == 1).all()

    # Đủ cụm (40 >= 30) nhưng chỉ 1 phiên (< 5).
    assert not summary["enough_n"].any()

    assert summary["p_perm_cluster"].notna().all()

    assert (
        summary["hits_cluster"]
        <= summary["n_signed_cluster"]
    ).all()


def test_enough_n_requires_both_clusters_and_sessions():
    assert (
        pl.summarize_event_study(
            _ev_frame(
                40,
                1,
                sessions=6,
            )
        )["enough_n"].all()
    )

    # 6 phiên nhưng chỉ 20 cụm.
    assert not (
        pl.summarize_event_study(
            _ev_frame(
                20,
                1,
                sessions=6,
            )
        )["enough_n"].any()
    )

    # 40 cụm nhưng chỉ 4 phiên.
    assert not (
        pl.summarize_event_study(
            _ev_frame(
                40,
                1,
                sessions=4,
            )
        )["enough_n"].any()
    )


def test_cluster_p_value_is_less_optimistic_than_news_level_when_news_are_duplicated():
    rng = np.random.default_rng(11)

    rows = []

    t0 = pd.Timestamp(
        "2026-12-15 14:30",
        tz="UTC",
    )

    for cluster in range(30):
        outcome = float(rng.normal())
        score = float(rng.normal())

        for j in range(8):
            rows.append(
                {
                    "news_id": f"n{cluster}_{j}",
                    "symbol": "AAPL",
                    "published_at": (
                        t0
                        + pd.Timedelta(
                            minutes=cluster,
                            seconds=j,
                        )
                    ),
                    "label": "positive",
                    "score": score + 0.001 * j,
                    "k": 1,
                    "ret": 0,
                    "peer_ret": 0,
                    "excess": outcome + 0.0 * j,
                }
            )

    summary = pl.summarize_event_study(
        pd.DataFrame(rows)
    )

    result = summary.iloc[0]

    assert result["n"] == 240
    assert result["n_clusters"] == 30

    # Nhiều tin gần giống nhau trong cùng cụm có thể làm p-value
    # theo tin lạc quan hơn p-value tính theo cụm.
    assert (
        result["p_perm_cluster"]
        >= result["p_perm"]
    )


def test_inference_limits_text_has_run_numbers_and_structural_caveats():
    summary = pl.summarize_event_study(
        _ev_frame(
            40,
            3,
            sessions=1,
        )
    )

    lines = pl.inference_limits(
        summary,
        120,
    )

    assert "120 tin → 40 cụm" in lines[0]
    assert "1 phiên" in lines[0]
    assert "CHƯA ĐỦ" in lines[0]

    text = " ".join(lines)

    for phrase in (
        "chồng lấn",
        "Bonferroni",
        "tương quan cao",
        "nhân quả",
        "Sức mạnh kiểm định thấp",
    ):
        assert phrase in text

    assert (
        pl.inference_limits(
            pd.DataFrame(),
            0,
        )
        == ["Chưa có cặp tin–giá nào để kiểm định."]
    )