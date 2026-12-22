import json
import sqlite3
from datetime import datetime, timezone

import numpy as np
import pandas as pd
import pytest

from modules.sentiment import config as cfg, news_sources, price_link as pl, storage
from modules.sentiment.dashboard_settings import load_dashboard_settings, save_dashboard_settings
from modules.sentiment.news_collector import unseen_symbol_links
from modules.sentiment.pipeline import process_articles
from modules.sentiment.preprocess import clean_text, dedupe, preprocess, relevance
from modules.sentiment.sentiment import FinBertAnalyzer, LexiconAnalyzer, detect_language


@pytest.fixture(autouse=True)
def use_report_window_for_time_series_tests(monkeypatch):
    monkeypatch.setattr(cfg, "WINDOW_SECONDS", 60)
    monkeypatch.setattr(pl, "W", 60)


def art(i, headline, sym="AAPL", t="2026-12-15T16:15:40Z", summary="", syms=None):
    return {"id": f"x:{i}", "provider": "t", "source": "t", "published_at": t, "headline": headline,
            "summary": summary, "url": "", "symbols": syms or [sym], "author": ""}


def test_clean_text_html_url_quotes():
    t = clean_text("<p>Apple &amp; friends \u2019 rally https://x.com/a read more here</p>")
    assert t == "Apple & friends ' rally"


def test_dedupe_near_duplicates():
    a = [art(1, "Apple shares surge after record sales"), art(2, "Apple shares surge after record sales!"),
         art(3, "Tesla recalls vehicles")]
    assert len(dedupe(a)) == 2


def test_relevance_and_roundup_filter():
    assert relevance("Apple beats estimates", "", "AAPL") == "headline"
    assert relevance("Stocks to watch", "Tesla and others", "TSLA") == "summary"
    rows = preprocess([art(1, "Ten stocks to watch today", syms=["AAPL", "MSFT", "NVDA", "TSLA", "AMZN"])])
    assert rows == []  # bản tin tổng hợp gắn 5 mã mà không nhắc tên công ty bị loại


def test_dashboard_settings_save_and_reload_all_preferences(tmp_path):
    settings_path = tmp_path / "dashboard_settings.json"
    settings = load_dashboard_settings(settings_path, ["AAPL", "MSFT"])
    settings.update({
        "auto_refresh": False,
        "refresh_interval_s": 30,
        "model": "lexicon",
        "symbols": ["MSFT"],
        "half_life_minutes": 45,
    })

    save_dashboard_settings(settings, settings_path)

    assert load_dashboard_settings(settings_path, ["AAPL", "MSFT"]) == settings


def test_dashboard_settings_reject_invalid_refresh_interval(tmp_path):
    settings = load_dashboard_settings(tmp_path / "dashboard_settings.json", ["AAPL"])
    settings["refresh_interval_s"] = 4

    with pytest.raises(ValueError, match="refresh_interval_s"):
        save_dashboard_settings(settings, tmp_path / "dashboard_settings.json")


def test_dashboard_settings_migrates_old_relevance_preference(tmp_path):
    settings_path = tmp_path / "dashboard_settings.json"
    settings_path.write_text(json.dumps({
        "auto_refresh": True,
        "refresh_interval_s": 15,
        "model": "finbert",
        "symbols": ["AAPL"],
        "min_relevance": "headline",
        "half_life_minutes": 30,
    }), encoding="utf-8")

    settings = load_dashboard_settings(settings_path, ["AAPL"])

    assert "min_relevance" not in settings


def test_lexicon_polarity_and_negation():
    a = LexiconAnalyzer()
    pos, neg, neu, negated = a.analyze(["Stock surges on record profit", "Shares plunge after fraud probe",
                                        "Company holds annual meeting", "Company does not miss estimates"])
    assert pos["label"] == "positive" and neg["label"] == "negative" and neu["label"] == "neutral"
    assert negated["label"] == "positive"
    assert abs(pos["p_neg"] + pos["p_neu"] + pos["p_pos"] - 1) < 1e-3 and -1 <= pos["score"] <= 1


def test_vietnamese_input_uses_vietnamese_lexicon():
    assert detect_language("Cổ phiếu tăng mạnh, lợi nhuận vượt kỳ vọng") == "vi"
    assert detect_language("Co phieu giam manh sau bao cao thua lo") == "vi"
    assert detect_language("Apple shares surge after record sales") == "en"

    positive, negative = LexiconAnalyzer().analyze([
        "Cổ phiếu tăng mạnh, lợi nhuận vượt kỳ vọng",
        "Cổ phiếu giảm sâu sau báo cáo thua lỗ",
    ])
    assert positive["label"] == "positive" and positive["score"] > 0
    assert negative["label"] == "negative" and negative["score"] < 0


def test_finbert_wrapper_with_fake_pipeline():
    fake = lambda texts, batch_size: [[{"label": "positive", "score": 0.7}, {"label": "negative", "score": 0.1},
                                       {"label": "neutral", "score": 0.2}] for _ in texts]
    r = FinBertAnalyzer(pipe=fake).analyze(["x"])[0]
    assert r["label"] == "positive" and r["score"] == pytest.approx(0.6) and r["model"] == "finbert"


def test_process_and_storage_idempotent(tmp_path):
    db = tmp_path / "n.db"
    arts = [art(1, "Apple shares surge, beats estimates"), art(2, "Tesla recalls cars amid probe", sym="TSLA")]
    process_articles(arts, LexiconAnalyzer(), db_path=db)
    process_articles(arts, LexiconAnalyzer(), db_path=db)  # chạy lại không sinh dòng trùng
    df = storage.load(db)
    assert len(df) == 2 and set(df["label"]) == {"positive", "negative"}


def make_prices():
    ts = pd.date_range("2026-12-15T16:01:00Z", periods=10, freq="60s")
    rows = []
    for sym, step in {"AAPL": 1.0, "MSFT": 0.0, "NVDA": 0.0, "TSLA": 0.0, "AMZN": 0.0}.items():
        for i, t in enumerate(ts):
            rows.append({"symbol": sym, "timestamp": t, "price": 100 + step * i, "volume": 1})
    return pd.DataFrame(rows)


def make_news(score, label):
    return pd.DataFrame([{"news_id": "n1", "symbol": "AAPL", "published_at": pd.Timestamp("2026-12-15T16:03:30Z"),
                          "label": label, "score": score, "provider": "t", "model": "lexicon"}])


def test_price_loader_reports_missing_contract_columns(tmp_path):
    path = tmp_path / "prices.csv"
    path.write_text("symbol,price\nAAPL,100\n", encoding="utf-8")
    with pytest.raises(ValueError, match="thiếu cột bắt buộc"):
        pl.load_prices(path)


def test_price_loader_prefers_sqlite_over_csv(tmp_path, monkeypatch):
    db_path = tmp_path / "pipeline.db"
    csv_path = tmp_path / "processed_prices.csv"
    with sqlite3.connect(db_path) as con:
        con.execute(
            "CREATE TABLE agg_prices (symbol TEXT, timestamp TEXT, price REAL, volume INTEGER, "
            "data_source TEXT, run_id TEXT, trade_count INTEGER)"
        )
        con.execute(
            "INSERT INTO agg_prices VALUES (?, ?, ?, ?, ?, ?, ?)",
            ("AAPL", "2026-12-15T16:01:00Z", 123.0, 10, "live", "run-db", 2),
        )
    csv_path.write_text(
        "symbol,timestamp,price,volume\nAAPL,2026-12-15T16:01:00Z,999,1\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(cfg, "PRICES_DB", db_path)
    monkeypatch.setattr(cfg, "PRICES_CSV", csv_path)

    prices = pl.load_prices()

    assert prices.iloc[0]["price"] == 123.0
    assert prices.iloc[0]["data_source"] == "live"


def test_price_loader_does_not_fall_back_to_stale_csv_when_sqlite_is_empty(tmp_path, monkeypatch):
    db_path = tmp_path / "pipeline.db"
    csv_path = tmp_path / "processed_prices.csv"
    with sqlite3.connect(db_path) as con:
        con.execute(
            "CREATE TABLE agg_prices (symbol TEXT, timestamp TEXT, price REAL, volume INTEGER, "
            "data_source TEXT, run_id TEXT, trade_count INTEGER)"
        )
    csv_path.write_text(
        "symbol,timestamp,price,volume\nAAPL,2026-12-15T16:01:00Z,999,1\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(cfg, "PRICES_DB", db_path)
    monkeypatch.setattr(cfg, "PRICES_CSV", csv_path)

    prices = pl.load_prices()

    assert prices.empty


def test_news_article_is_republished_for_a_newly_selected_symbol():
    article = {"id": "article-1", "symbols": ["AAPL", "MSFT"]}
    already_sent = {("article-1", "AAPL")}

    new_links = unseen_symbol_links(article, {"AAPL", "MSFT"}, already_sent)

    assert new_links == {("article-1", "MSFT")}
    assert unseen_symbol_links(article, {"AAPL", "MSFT"}, already_sent | new_links) == set()


def test_event_study_excess_return_math():
    ev = pl.event_study(make_news(0.9, "positive"), make_prices(), horizons=(1, 3))
    # tin 16:03:30 -> mốc cơ sở 16:03:00 (i=2, giá 102); sau 1 phút 103; thị trường đứng yên
    r1 = ev[ev["k"] == 1].iloc[0]
    assert r1["ret"] == pytest.approx((103 / 102 - 1) * 100)
    assert r1["excess"] == pytest.approx(r1["ret"])
    r3 = ev[ev["k"] == 3].iloc[0]
    assert r3["ret"] == pytest.approx((105 / 102 - 1) * 100)


def test_event_study_skips_news_outside_price_range():
    n = make_news(0.5, "positive")
    n["published_at"] = pd.Timestamp("2026-12-15T10:00:00Z")
    assert pl.event_study(n, make_prices()).empty


def test_event_study_skips_when_no_peer_price_is_available():
    prices = make_prices()
    prices = prices[prices["symbol"] == "AAPL"]

    assert pl.event_study(make_news(0.5, "positive"), prices).empty


def test_decayed_sentiment_no_lookahead_and_half_life():
    n = make_news(1.0, "positive")
    times = pd.DatetimeIndex(["2026-12-15T16:03:00Z", "2026-12-15T16:04:00Z", "2026-12-15T16:34:00Z"])
    x = pl.decayed_sentiment(n, "AAPL", times, half_life_min=30)
    assert x[0] == 0.0                          # tin chưa ra
    assert x[2] / x[1] == pytest.approx(0.5 ** ((30 - 0) / 30), rel=0.02)  # cách nhau 30 phút -> giảm một nửa


def test_correlation_perfect_and_binomial():
    st = pl.correlation_stats(range(20), range(20), n_perm=500)
    assert st["spearman"] == pytest.approx(1.0) and st["p_perm"] < 0.01
    assert pl.binom_two_sided(5, 10) == pytest.approx(1.0)
    assert pl.binom_two_sided(10, 10) == pytest.approx(2 / 1024)


def test_yahoo_parser(monkeypatch):
    xml = b"""<rss><channel><item><title>Apple rallies</title><link>https://y/a</link>
    <pubDate>Mon, 15 Dec 2026 16:10:00 +0000</pubDate><description>d</description></item></channel></rss>"""

    class R:
        content = xml
        status_code = 200
        headers = {}
        def raise_for_status(self): pass
    monkeypatch.setattr(news_sources.requests, "get", lambda *a, **k: R())
    out = news_sources.fetch_yahoo(["AAPL"])
    assert out[0]["published_at"] == "2026-12-15T16:10:00Z" and out[0]["symbols"] == ["AAPL"]


def test_auto_falls_back_to_yahoo_when_alpaca_denied(monkeypatch):
    def deny(*a, **k): raise news_sources.SourceUnavailable("403")
    monkeypatch.setattr(news_sources, "fetch_alpaca", deny)
    monkeypatch.setattr(news_sources, "fetch_yahoo", lambda s: [art(1, "Apple rallies", t="2026-12-15T16:10:00Z")])
    got, provider = news_sources.fetch_news(["AAPL"], datetime(2026, 12, 15, tzinfo=timezone.utc),
                                            datetime(2026, 12, 16, tzinfo=timezone.utc), "auto")
    assert provider == "yahoo" and len(got) == 1


def test_daily_analysis_assigns_after_close_to_next_session():
    dates = pd.bdate_range("2026-12-07", periods=8)
    rows = []
    for s in ["AAPL", "MSFT"]:
        for i, d in enumerate(dates):
            rows.append({"symbol": s, "date": d.strftime("%Y-%m-%d"), "close": 100 + i * (2 if s == "AAPL" else 1)})
    n = pd.DataFrame([{"news_id": "a", "symbol": "AAPL", "published_at": pd.Timestamp("2026-12-09T22:00:00Z"),  # 17:00 ET sau giờ đóng cửa
                       "label": "positive", "score": 0.8}])
    agg, _ = pl.daily_analysis(n, pd.DataFrame(rows))
    assert agg.iloc[0]["R"] == pd.Timestamp("2026-12-10")  # phiên kế tiếp của thứ Tư 9/12


def test_event_study_baseline_next_uses_only_prices_after_news():
    n = make_news(0.9, "positive")  # tin 16:03:30
    ev = pl.event_study(n, make_prices(), horizons=(1,), baseline="next")
    r = ev.iloc[0]
    assert r["ret"] == pytest.approx((104 / 103 - 1) * 100)  # từ 16:04:00 đến 16:05:00, không gồm phần trước tin


def test_state_panel_has_no_lookahead():
    prices = make_prices()
    early = make_news(1.0, "positive")
    late = pd.concat([early, pd.DataFrame([{"news_id": "n2", "symbol": "AAPL",
                      "published_at": pd.Timestamp("2026-12-15T16:08:30Z"), "label": "positive", "score": 1.0,
                      "provider": "t", "model": "lexicon"}])], ignore_index=True)
    a = pl.state_panel(early, prices)
    b = pl.state_panel(late, prices)
    cut = pd.Timestamp("2026-12-15T16:08:00Z")  # trước tin thứ hai: chỉ số cảm xúc phải y hệt
    pa = a[(a.symbol == "AAPL") & (a.timestamp <= cut)].reset_index(drop=True)
    pb = b[(b.symbol == "AAPL") & (b.timestamp <= cut)].reset_index(drop=True)
    assert pa["sentiment"].tolist() == pb["sentiment"].tolist()


def test_summary_flags_small_sample_and_bonferroni():
    ev = pl.event_study(make_news(0.9, "positive"), make_prices(), horizons=(1, 3))
    sm = pl.summarize_event_study(ev)
    assert not sm["enough_n"].any()


def test_source_log_records_denied_alpaca(monkeypatch, tmp_path):
    from modules.sentiment import config as cfg
    monkeypatch.setattr(cfg, "SOURCE_LOG", tmp_path / "log.jsonl")
    monkeypatch.setattr(news_sources, "fetch_alpaca", lambda *a, **k: (_ for _ in ()).throw(news_sources.SourceUnavailable("403", status=403)))
    monkeypatch.setattr(news_sources, "fetch_yahoo", lambda s: [art(1, "Apple rallies", t="2026-12-15T16:10:00Z")])
    news_sources.fetch_news(["AAPL"], datetime(2026, 12, 15, tzinfo=timezone.utc), datetime(2026, 12, 16, tzinfo=timezone.utc), "auto")
    rows = [json.loads(l) for l in (tmp_path / "log.jsonl").read_text().splitlines()]
    assert [(r["source"], r["ok"], r["status"]) for r in rows] == [("alpaca", False, 403), ("yahoo", True, 200)]


def test_finbert_and_lexicon_have_separate_status_paths():
    assert cfg.FINBERT_STATUS.name == "finbert_status.json"
    assert cfg.LEXICON_STATUS.name == "lexicon_status.json"
    assert cfg.FINBERT_STATUS != cfg.LEXICON_STATUS


# ------------------------------------------------------------------ giới hạn kiểm định: cụm độc lập và số phiên
def _ev_frame(n_clusters=40, per_cluster=3, sessions=1, seed=3):
    import numpy as np
    rng = np.random.default_rng(seed)
    rows = []
    t0 = pd.Timestamp("2026-12-15 14:30", tz="UTC")
    for c in range(n_clusters):
        sym = ["AAPL", "MSFT"][c % 2]
        ts = t0 + pd.Timedelta(days=c % sessions, minutes=c)
        outcome = float(rng.normal())                           # MỘT giá trị kết quả dùng chung cho mọi tin của cụm
        for j in range(per_cluster):
            for k in (1, 3):
                rows.append({"news_id": f"n{c}_{j}", "symbol": sym, "published_at": ts + pd.Timedelta(seconds=5 * j),
                             "label": "positive" if rng.random() > 0.5 else "negative", "score": float(rng.normal()), "k": k,
                             "ret": 0.0, "peer_ret": 0.0, "excess": outcome})
    return pd.DataFrame(rows)


def test_event_study_counts_independent_clusters_not_news():
    ev = _ev_frame(n_clusters=40, per_cluster=3, sessions=1)
    sm = pl.summarize_event_study(ev)
    assert (sm["n"] == 120).all() and (sm["n_clusters"] == 40).all()          # 120 tin chỉ là 40 quan sát độc lập
    assert (sm["n_sessions"] == 1).all()
    assert not sm["enough_n"].any()                                          # đủ cụm (40 ≥ 30) nhưng chỉ 1 phiên (< 5): chưa kết luận
    assert sm["p_perm_cluster"].notna().all() and (sm["hits_cluster"] <= sm["n_signed_cluster"]).all()


def test_enough_n_requires_both_clusters_and_sessions():
    assert pl.summarize_event_study(_ev_frame(40, 1, sessions=6))["enough_n"].all()
    assert not pl.summarize_event_study(_ev_frame(20, 1, sessions=6))["enough_n"].any()      # 6 phiên nhưng chỉ 20 cụm
    assert not pl.summarize_event_study(_ev_frame(40, 1, sessions=4))["enough_n"].any()      # 40 cụm nhưng 4 phiên


def test_cluster_p_value_is_less_optimistic_than_news_level_when_news_are_duplicated():
    import numpy as np
    rng = np.random.default_rng(11)
    rows, t0 = [], pd.Timestamp("2026-12-15 14:30", tz="UTC")
    for c in range(30):
        outcome, score = float(rng.normal()), float(rng.normal())
        for j in range(8):                                     # 8 tin gần như giống nhau trong cùng cụm
            rows.append({"news_id": f"n{c}_{j}", "symbol": "AAPL", "published_at": t0 + pd.Timedelta(minutes=c, seconds=j),
                         "label": "positive", "score": score + 0.001 * j, "k": 1, "ret": 0, "peer_ret": 0, "excess": outcome + 0.0 * j})
    sm = pl.summarize_event_study(pd.DataFrame(rows))
    r = sm.iloc[0]
    assert r["n"] == 240 and r["n_clusters"] == 30
    assert r["p_perm_cluster"] >= r["p_perm"]                   # số quan sát giả (pseudo-replication) làm p theo tin nhỏ hơn thực chất


def test_inference_limits_text_has_run_numbers_and_structural_caveats():
    sm = pl.summarize_event_study(_ev_frame(40, 3, sessions=1))
    lines = pl.inference_limits(sm, 120)
    assert "120 tin → 40 cụm" in lines[0] and "1 phiên" in lines[0] and "CHƯA ĐỦ" in lines[0]
    text = " ".join(lines)
    for needle in ("chồng lấn", "Bonferroni", "tương quan cao", "nhân quả", "Sức mạnh kiểm định thấp"):
        assert needle in text
    assert pl.inference_limits(pd.DataFrame(), 0) == ["Chưa có cặp tin–giá nào để kiểm định."]
