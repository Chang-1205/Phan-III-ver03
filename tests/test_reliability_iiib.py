"""Kiểm thử độ tin cậy III.B: commit offset thủ công, delivery callback, retry, truy vấn chồng lấn, phạm vi ngôn ngữ."""
import json
from pathlib import Path
from datetime import datetime, timezone

import pytest

from modules.sentiment import config as cfg
from modules.sentiment import news_collector as nc
from modules.sentiment import news_sources, sentiment_worker as sw, storage
from modules.sentiment.pipeline import process_articles
from modules.sentiment.preprocess import preprocess
from modules.sentiment.sentiment import FinBertAnalyzer, LexiconAnalyzer, detect_language

ROOT_DIR = Path(__file__).resolve().parents[1]


# ------------------------------------------------------------------ giả lập Kafka
class Msg:
    def __init__(self, value, offset, partition=0, topic="news.raw", err=None):
        self._v, self._o, self._p, self._t, self._e = value, offset, partition, topic, err

    def value(self): return self._v
    def offset(self): return self._o
    def partition(self): return self._p
    def topic(self): return self._t
    def error(self): return self._e


class FakeConsumer:
    def __init__(self):
        self.committed, self.seeks = [], []

    def commit(self, offsets=None, asynchronous=False):
        self.committed.append([(tp.topic, tp.partition, tp.offset) for tp in offsets])

    def seek(self, tp):
        self.seeks.append((tp.topic, tp.partition, tp.offset))


class FakeProducer:
    def __init__(self, fail=False):
        self.fail, self.sent = fail, []

    def produce(self, topic, key=None, value=None, on_delivery=None):
        self.sent.append((topic, key, value))
        self._cb = getattr(self, "_cb", []) + [on_delivery]

    def poll(self, _t): pass

    def flush(self, _t=None):
        for cb in getattr(self, "_cb", []):
            if cb:
                cb(RuntimeError("broker down") if self.fail else None, None)
        self._cb = []
        return 0


def article(i, headline="Apple beats earnings estimates strongly", symbols=("AAPL",), summary=""):
    return {"id": f"t:{i}", "provider": "alpaca", "source": "x", "published_at": "2026-12-15T16:10:00Z",
            "headline": headline + f" {i}", "summary": summary, "url": "", "symbols": list(symbols), "author": ""}


@pytest.fixture(autouse=True)
def isolate(tmp_path, monkeypatch):
    monkeypatch.setattr(cfg, "NEWS_DB", tmp_path / "n.db")
    monkeypatch.setattr(cfg, "NEWS_CSV", tmp_path / "n.csv")
    monkeypatch.setattr(cfg, "DEAD_LETTER", tmp_path / "dead.jsonl")
    monkeypatch.setattr(cfg, "SYMBOLS", ["AAPL", "MSFT", "NVDA", "TSLA", "AMZN"])
    yield


# ------------------------------------------------------------------ worker: commit sau khi lưu
def test_worker_commits_offsets_only_after_store_and_delivery():
    consumer, producer, stats = FakeConsumer(), FakeProducer(), {}
    msgs = [Msg(json.dumps(article(i)).encode(), 10 + i) for i in range(3)]
    assert sw.handle_batch(consumer, msgs, LexiconAnalyzer(), producer, stats) is True
    assert consumer.committed == [[("news.raw", 0, 13)]]           # offset kế tiếp của message cuối
    assert len(storage.load()) == 3                                 # đã lưu SQLite trước khi commit
    assert all(t == cfg.TOPIC_NEWS_SCORED for t, _, _ in producer.sent)


def test_worker_does_not_commit_when_delivery_to_scored_fails():
    consumer, producer, stats = FakeConsumer(), FakeProducer(fail=True), {}
    msgs = [Msg(json.dumps(article(1)).encode(), 5), Msg(json.dumps(article(2)).encode(), 6)]
    assert sw.handle_batch(consumer, msgs, LexiconAnalyzer(), producer, stats) is False
    assert consumer.committed == []
    assert consumer.seeks == [("news.raw", 0, 5)]                   # quay về đầu lô để đọc lại
    assert stats["retries"] == 1


def test_worker_rereading_a_batch_does_not_duplicate_rows():
    consumer, producer = FakeConsumer(), FakeProducer()
    msgs = [Msg(json.dumps(article(1)).encode(), 0)]
    sw.handle_batch(consumer, msgs, LexiconAnalyzer(), producer, {})
    sw.handle_batch(consumer, msgs, LexiconAnalyzer(), producer, {})   # at-least-once: đọc lại
    assert len(storage.load()) == 1


def test_worker_isolates_bad_json_into_dead_letter_and_still_commits():
    consumer, producer, stats = FakeConsumer(), FakeProducer(), {}
    msgs = [Msg(b"{not json", 0), Msg(json.dumps(article(1)).encode(), 1)]
    assert sw.handle_batch(consumer, msgs, LexiconAnalyzer(), producer, stats) is True
    assert stats["dead_lettered"] == 1 and len(storage.load()) == 1
    assert "invalid_json" in cfg.DEAD_LETTER.read_text(encoding="utf-8")
    assert consumer.committed == [[("news.raw", 0, 2)]]


def test_worker_isolates_poison_article_but_keeps_good_ones():
    class Picky(LexiconAnalyzer):
        def analyze(self, texts):
            if any("POISON" in t for t in texts):
                raise ValueError("mô hình lỗi")
            return super().analyze(texts)

    consumer, producer, stats = FakeConsumer(), FakeProducer(), {}
    msgs = [Msg(json.dumps(article(1, "POISON Apple rallies on news")).encode(), 0),
            Msg(json.dumps(article(2)).encode(), 1)]
    assert sw.handle_batch(consumer, msgs, Picky(), producer, stats) is True
    assert stats["dead_lettered"] == 1 and len(storage.load()) == 1
    assert consumer.committed == [[("news.raw", 0, 2)]]


# ------------------------------------------------------------------ phạm vi ngôn ngữ FinBERT
class FakePipe:
    def __init__(self): self.seen = []

    def __call__(self, texts, batch_size=16):
        self.seen += list(texts)
        return [[{"label": "positive", "score": 0.8}, {"label": "neutral", "score": 0.15},
                 {"label": "negative", "score": 0.05}] for _ in texts]


def test_language_detection_vi_en_other():
    assert detect_language("Apple beats earnings estimates as iPhone sales rise") == "en"
    assert detect_language("Cổ phiếu Apple tăng mạnh sau báo cáo lợi nhuận") == "vi"
    assert detect_language("苹果公司发布强劲财报，股价上涨") == "other"
    assert detect_language("Apple supera las expectativas de ganancias para el año con los resultados de la compañía") == "other"


def test_finbert_never_scores_non_english_but_lexicon_scores_vietnamese():
    pipe = FakePipe()
    fin = FinBertAnalyzer(pipe=pipe)
    arts = [article(1), article(2, "Cổ phiếu Apple tăng mạnh sau báo cáo lợi nhuận quý"),
            article(3, "苹果公司发布强劲财报股价上涨")]
    stats = {}
    scored = process_articles(arts, fin, stats=stats)
    assert [r["news_id"] for r in scored] == ["t:1"]
    assert all("Cổ phiếu" not in t and "苹果" not in t for t in pipe.seen)   # FinBERT không nhận văn bản ngoài phạm vi
    assert stats["skipped_language"] == 2
    lex = process_articles(arts, LexiconAnalyzer())
    assert {r["news_id"] for r in lex} >= {"t:1", "t:2"}
    assert {r["language"] for r in preprocess(arts)} == {"en", "vi", "other"}


# ------------------------------------------------------------------ collector: delivery callback + retry + overlap
def test_collector_marks_seen_only_after_delivery_confirmed():
    seen = set()
    tracker = nc.DeliveryTracker(seen)
    a = article(1)
    ok = nc.send_articles(FakeProducer(), tracker, [(a, {("t:1", "AAPL")})])
    assert ok == 0 and ("t:1", "AAPL") in seen and tracker.confirmed == 1


def test_collector_keeps_failed_article_for_retry_then_drops_after_max_attempts():
    seen = set()
    tracker = nc.DeliveryTracker(seen, max_attempts=2)
    a, links = article(1), {("t:1", "AAPL")}
    assert nc.send_articles(FakeProducer(fail=True), tracker, [(a, links)]) == 1
    assert not seen and "t:1" in tracker.retry                      # chưa seen, chờ gửi lại
    article_, links_, _ = tracker.retry.pop("t:1")
    assert nc.send_articles(FakeProducer(fail=True), tracker, [(article_, links_)]) == 0
    assert tracker.dropped == 1 and not seen
    assert "collector_send_failed" in cfg.DEAD_LETTER.read_text(encoding="utf-8")


def test_collector_recovers_when_broker_comes_back():
    seen = set()
    tracker = nc.DeliveryTracker(seen)
    a, links = article(1), {("t:1", "AAPL")}
    nc.send_articles(FakeProducer(fail=True), tracker, [(a, links)])
    items = [(x, y) for x, y, _ in tracker.retry.values()]
    tracker.retry.clear()
    assert nc.send_articles(FakeProducer(), tracker, items) == 0 and ("t:1", "AAPL") in seen


def test_overlapping_query_window_never_moves_past_overlap_or_before_initial():
    t = lambda m: datetime(2026, 12, 15, 16, m, tzinfo=timezone.utc)
    assert nc.next_query_start(t(30), t(0), 600) == t(20)          # lùi 10 phút để bắt tin đến muộn
    assert nc.next_query_start(t(5), t(0), 600) == t(0)            # không lùi quá mốc ban đầu


# ------------------------------------------------------------------ retry HTTP
def test_get_with_retry_retries_429_and_5xx_but_not_403(monkeypatch):
    class R:
        def __init__(self, code): self.status_code, self.headers = code, {}

    def run(codes):
        it = iter(codes)
        calls = []
        monkeypatch.setattr(news_sources.requests, "get", lambda *a, **k: (calls.append(1), R(next(it)))[1])
        r = news_sources.get_with_retry("http://x", retries=3, sleep=lambda s: None)
        return r.status_code, len(calls)

    assert run([429, 503, 200]) == (200, 3)
    assert run([403, 200]) == (403, 1)                              # 403 không retry
    assert run([500, 500, 500, 500]) == (500, 4)                     # hết số lần thử


def test_get_with_retry_raises_after_network_errors(monkeypatch):
    def boom(*a, **k): raise news_sources.requests.ConnectionError("down")
    monkeypatch.setattr(news_sources.requests, "get", boom)
    with pytest.raises(news_sources.requests.RequestException):
        news_sources.get_with_retry("http://x", retries=2, sleep=lambda s: None)


# ------------------------------------------------------------------ đánh giá: cùng tập tin, tập nhãn tay chung, nguồn tin
def test_model_coverage_explains_lexicon_only_by_language():
    from modules.sentiment.evaluate import model_coverage
    arts = [article(1), article(2, "Cổ phiếu Apple tăng mạnh sau báo cáo lợi nhuận quý")]
    process_articles(arts, FinBertAnalyzer(pipe=FakePipe()))
    process_articles(arts, LexiconAnalyzer())
    cov = model_coverage(storage.load())
    assert cov["common"] == 1 and cov["only"]["lexicon"] == 1 and cov["only"]["finbert"] == 0
    assert cov["explained_by_language"]["lexicon_only"] == 1


def test_gold_comparison_uses_same_samples_supported_by_all_models(tmp_path):
    import pandas as pd
    from modules.sentiment.evaluate import evaluate_gold_common
    gold = tmp_path / "gold.csv"
    pd.DataFrame({"headline": ["Apple beats earnings estimates strongly", "Tesla shares plunge after recall",
                               "Cổ phiếu tăng mạnh, lợi nhuận vượt kỳ vọng"],
                  "summary": ["", "", ""], "human_label": ["positive", "negative", "positive"]}).to_csv(gold, index=False)
    reps, info = evaluate_gold_common(gold, [LexiconAnalyzer(), FinBertAnalyzer(pipe=FakePipe())])
    assert info == {"n_total": 3, "n_common": 2, "n_excluded_language": 1}
    assert reps["lexicon"]["n"] == reps["finbert"]["n"] == 2


def test_source_quality_separates_coverage_from_quality():
    from modules.sentiment.evaluate import source_quality_report
    process_articles([article(1), article(2, "Market wrap today", symbols=("AAPL", "MSFT"), summary="")], LexiconAnalyzer())
    q = source_quality_report(storage.load())
    row = q.iloc[0]
    assert row["ma_duoc_phu"] == 2 and row["do_phu_ma_%"] == pytest.approx(40.0)
    assert 0 <= row["ty_le_headline_%"] <= 100 and row["ty_le_chi_tag_%"] + row["ty_le_headline_%"] <= 100.0001


# ------------------------------------------------------------------ lỗi gửi tức thời (BufferError, KafkaException)
class FlakyProducer(FakeProducer):
    """produce() ném BufferError `buffer_errors` lần đầu (hàng đợi đầy) rồi thành công; poll() xả hàng đợi."""

    def __init__(self, buffer_errors=0, raise_exc=None):
        super().__init__()
        self.buffer_errors, self.raise_exc, self.polls = buffer_errors, raise_exc, 0

    def produce(self, topic, key=None, value=None, on_delivery=None):
        if self.raise_exc:
            raise self.raise_exc
        if self.buffer_errors > 0:
            self.buffer_errors -= 1
            raise BufferError("Local: Queue full")
        super().produce(topic, key=key, value=value, on_delivery=on_delivery)

    def poll(self, t):
        self.polls += 1


def test_buffer_error_is_retried_after_polling_not_treated_as_lost():
    prod = FlakyProducer(buffer_errors=2)
    scored = [{"symbol": "AAPL", "news_id": "t:1"}]
    assert sw.deliver_scored(prod, scored, "news.scored") == 0
    assert len(prod.sent) == 1 and prod.polls >= 2          # đã xả hàng đợi giữa các lần thử


def test_persistent_buffer_error_makes_batch_retryable_without_commit():
    prod = FlakyProducer(buffer_errors=999)
    assert sw.deliver_scored(prod, [{"symbol": "AAPL", "news_id": "t:1"}], "news.scored") == 1
    consumer = FakeConsumer()
    msgs = [Msg(json.dumps(article(1)).encode(), 7)]
    assert sw.handle_batch(consumer, msgs, LexiconAnalyzer(), prod, {}) is False
    assert consumer.committed == [] and consumer.seeks == [("news.raw", 0, 7)]


def test_immediate_kafka_exception_counts_as_failure_and_blocks_commit():
    class KafkaLikeError(Exception):
        pass
    prod = FlakyProducer(raise_exc=KafkaLikeError("Unknown topic"))
    consumer = FakeConsumer()
    msgs = [Msg(json.dumps(article(1)).encode(), 3)]
    assert sw.handle_batch(consumer, msgs, LexiconAnalyzer(), prod, {}) is False
    assert consumer.committed == []


def test_collector_buffer_error_is_retried_then_confirmed():
    seen = set()
    tracker = nc.DeliveryTracker(seen)
    prod = FlakyProducer(buffer_errors=1)
    assert nc.send_articles(prod, tracker, [(article(1), {("t:1", "AAPL")})]) == 0
    assert ("t:1", "AAPL") in seen


def test_collector_immediate_error_goes_to_retry_queue():
    seen = set()
    tracker = nc.DeliveryTracker(seen)
    prod = FlakyProducer(raise_exc=ValueError("msg too large"))
    assert nc.send_articles(prod, tracker, [(article(1), {("t:1", "AAPL")})]) == 1
    assert not seen and "t:1" in tracker.retry


# ------------------------------------------------------------------ setup_flink
def test_setup_flink_verifies_sha1_before_writing(tmp_path):
    import hashlib, importlib.util, pathlib
    spec = importlib.util.spec_from_file_location("setup_flink", pathlib.Path(__file__).parents[1] / "scripts" / "setup_flink.py")
    sf = importlib.util.module_from_spec(spec); spec.loader.exec_module(sf)
    data = b"PK-fake-jar"
    good = lambda url: (hashlib.sha1(data).hexdigest() + "  x").encode() if url.endswith(".sha1") else data
    bad = lambda url: b"0" * 40 if url.endswith(".sha1") else data
    dest = tmp_path / "jars" / "k.jar"
    assert sf.download("9.9-9.9", dest, fetcher=good) == dest and dest.read_bytes() == data
    dest2 = tmp_path / "jars" / "k2.jar"
    with pytest.raises(RuntimeError, match="SHA-1"):
        sf.download("9.9-9.9", dest2, fetcher=bad)
    assert not dest2.exists()                                  # JAR hỏng không được ghi ra đĩa
    assert sf.jar_url("5.1.0-2.3").endswith("flink-sql-connector-kafka-5.1.0-2.3.jar")


def test_setup_flink_is_pinned_and_never_falls_back(tmp_path):
    import hashlib, importlib.util, pathlib, urllib.error
    spec = importlib.util.spec_from_file_location("setup_flink2", pathlib.Path(__file__).parents[1] / "scripts" / "setup_flink.py")
    sf = importlib.util.module_from_spec(spec); spec.loader.exec_module(sf)
    assert sf.CONNECTOR_VERSION == "5.1.0-2.3" and not hasattr(sf, "download_first_available")

    def not_found(url):
        raise urllib.error.HTTPError(url, 404, "Not Found", {}, None)

    with pytest.raises(urllib.error.HTTPError):                    # 404: báo lỗi, KHÔNG lùi sang phiên bản khác
        sf.download(sf.CONNECTOR_VERSION, tmp_path / "k.jar", not_found)
    assert not (tmp_path / "k.jar").exists()
    data = b"PK-jar"
    ok = lambda url: (hashlib.sha1(data).hexdigest().encode() if url.endswith(".sha1") else data)
    sf.download(sf.CONNECTOR_VERSION, tmp_path / "k2.jar", ok)
    assert (tmp_path / "k2.version").read_text().strip() == "5.1.0-2.3"


def test_setup_flink_check_flags_wrong_recorded_version(tmp_path, monkeypatch):
    import importlib.util, pathlib
    spec = importlib.util.spec_from_file_location("setup_flink3", pathlib.Path(__file__).parents[1] / "scripts" / "setup_flink.py")
    sf = importlib.util.module_from_spec(spec); spec.loader.exec_module(sf)
    jar = tmp_path / "flink-sql-connector-kafka.jar"
    jar.write_bytes(b"x" * 1_100_000)
    monkeypatch.setattr(sf, "VERSION_FILE", tmp_path / "flink-sql-connector-kafka.version")
    sf.VERSION_FILE.write_text("4.0.1-2.0\n")
    monkeypatch.setattr(sf, "installed_flink_version", lambda: "2.3.1")
    res = {name: (ok, detail) for name, ok, detail in sf.check(jar)}
    wrong = [v for k, v in res.items() if k.startswith("Phiên bản connector ghi nhận")][0]
    assert wrong[0] is False and "4.0.1-2.0" in wrong[1]


# ------------------------------------------------------------------ Collector: nguồn tin lỗi kéo dài
def _state(t0):
    return nc.CollectorState(t0)


def test_collector_prolonged_source_outage_keeps_cutoff_and_recovers_missed_articles():
    from datetime import timedelta
    t0 = datetime(2026, 12, 15, 14, 0, tzinfo=timezone.utc)
    st = _state(t0)
    prod = FakeProducer()
    queries = []

    def down(symbols, start, end, source):
        queries.append((start, end))
        raise news_sources.SourceUnavailable("HTTP 503 sau khi retry", status=503)

    for i in range(10):                                       # nguồn hỏng 10 lượt liên tiếp
        assert nc.run_cycle(st, ["AAPL"], "auto", 600, prod, fetch=down, now=t0 + timedelta(minutes=i + 1)) is False
    assert st.errors == 10 and st.consecutive_failures == 10
    assert st.last_success_end == t0 and len({q[0] for q in queries}) == 1   # mốc KHÔNG tiến: không bỏ khoảng thời gian bị lỡ
    assert nc.next_sleep(60, st.consecutive_failures) == 60 * 8              # giãn khoảng chờ nhưng có trần

    outage_article = article(1)                               # tin đăng trong lúc nguồn hỏng
    def recovered(symbols, start, end, source):
        assert start == t0                                   # truy vấn phủ cả khoảng đã lỡ
        return [outage_article], "alpaca"

    assert nc.run_cycle(st, ["AAPL"], "auto", 600, prod, fetch=recovered, now=t0 + timedelta(minutes=11)) is True
    assert st.consecutive_failures == 0 and st.sent == 1 and ("t:1", "AAPL") in st.seen
    assert st.last_success_end == t0 + timedelta(minutes=11) and st.last_error == ""


def test_collector_cutoff_does_not_advance_while_broker_rejects_articles():
    from datetime import timedelta
    t0 = datetime(2026, 12, 15, 14, 0, tzinfo=timezone.utc)
    st = _state(t0)
    fetch = lambda symbols, start, end, source: ([article(1)], "alpaca")
    assert nc.run_cycle(st, ["AAPL"], "auto", 600, FakeProducer(fail=True), fetch=fetch, now=t0 + timedelta(minutes=1)) is False
    assert st.last_success_end == t0 and not st.seen and st.tracker.retry          # chờ gửi lại, chưa mất tin
    assert nc.run_cycle(st, ["AAPL"], "auto", 600, FakeProducer(), fetch=fetch, now=t0 + timedelta(minutes=2)) is True
    assert ("t:1", "AAPL") in st.seen and st.sent == 1


def test_get_with_retry_persistent_503_exhausts_retries_and_returns_last_response(monkeypatch):
    calls = []

    class R:
        status_code, headers = 503, {}

    monkeypatch.setattr(news_sources.requests, "get", lambda *a, **k: (calls.append(1), R())[1])
    r = news_sources.get_with_retry("http://x", retries=4, sleep=lambda s: None)
    assert r.status_code == 503 and len(calls) == 5                    # 1 lần đầu + 4 retry rồi dừng, không lặp vô hạn


# ------------------------------------------------------------------ alias khi đổi mã
def test_aliases_json_extends_defaults_and_flags_missing(tmp_path):
    import json as _json
    p = tmp_path / "aliases.json"
    p.write_text(_json.dumps({"_ghi_chu": "bỏ qua", "GOOGL": ["Google", "Alphabet"], "aapl": ["apple inc"]}), encoding="utf-8")
    al = cfg.load_aliases(p)
    assert al["GOOGL"] == ["google", "alphabet"] and al["AAPL"] == ["apple inc"] and "MSFT" in al
    assert cfg.missing_aliases(["AAPL", "GOOGL", "XYZ"], al) == ["XYZ"]
    (tmp_path / "bad.json").write_text("{không phải json", encoding="utf-8")
    assert "AAPL" in cfg.load_aliases(tmp_path / "bad.json")           # file hỏng: dùng mặc định, không sập


def test_shipped_aliases_json_covers_the_example_replacement_symbols(monkeypatch):
    al = cfg.load_aliases()
    monkeypatch.setattr(cfg, "SYMBOLS", ["GOOGL", "META", "AMD", "COST", "WMT"])
    monkeypatch.setattr(cfg, "ALIASES", al)
    assert not cfg.missing_aliases(["GOOGL", "META", "AMD", "COST", "WMT"], al)
    rows = preprocess([article(1, "Google unveils new Gemini model", symbols=("GOOGL",))])
    assert rows and rows[0]["relevance"] == "headline"


# ------------------------------------------------------------------ scripts kiểm chứng (logic, không cần mạng/Redpanda)
def _load_script(name):
    import importlib.util, pathlib
    spec = importlib.util.spec_from_file_location(name, pathlib.Path(__file__).parents[1] / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
    return mod


def test_verify_finbert_checks_with_fake_model_and_pin(tmp_path, monkeypatch):
    vf = _load_script("verify_finbert")
    analyzer = FinBertAnalyzer(pipe=FakePipe())
    checks = vf.run_check(analyzer, tmp_path / "v.db")
    assert all(ok for ok, _ in checks), checks
    # ghim phiên bản: thay hai dòng chưa ghim, giữ nguyên các dòng khác
    req = tmp_path / "req.txt"
    req.write_text("# CHƯA ghim phiên bản\ntransformers\ntorch\n", encoding="utf-8")
    monkeypatch.setattr(vf, "version", lambda name: {"torch": "2.9.9", "transformers": "4.99.0"}[name])
    assert "torch==2.9.9" in vf.pin_requirements(req)
    text = req.read_text(encoding="utf-8")
    assert "transformers==4.99.0" in text and "torch==2.9.9" in text and "CHƯA ghim" not in text


def test_verify_redpanda_flow_validates_agg_messages():
    vr = _load_script("verify_redpanda_flow")
    good = {"symbol": "AAPL", "data_source": "live", "run_id": "r", "run_count": 1, "window_start": "a", "window_end": "b",
            "open_price": 10.0, "high_price": 11.0, "low_price": 9.0, "close_price": 10.5, "volume": 5, "trade_count": 2,
            "last_event_ms": 1, "last_ingest_ms": 2}
    assert vr.validate_agg(good) == []
    assert vr.validate_agg({**good, "high_price": 9.5})                        # high < open/close
    assert vr.validate_agg({k: v for k, v in good.items() if k != "run_count"}) == ["thiếu trường run_count"]
    assert vr.missing_fields({"symbol": "A"}, vr.RAW_FIELDS) and "trade_id" in vr.RAW_FIELDS


def test_preflight_helpers(monkeypatch):
    pf = _load_script("preflight")
    monkeypatch.setattr(pf.shutil, "which", lambda name: None)
    assert pf.check_java()[0] == pf.FAIL
    assert pf.check_python()[0] in (pf.OK, pf.FAIL)


def test_crosscheck_alpaca_bars_alignment_and_tolerance():
    import pandas as pd
    cc = _load_script("crosscheck_alpaca_history")
    ours = pd.DataFrame([
        {"symbol": "AAPL", "timestamp": "2026-12-19T14:31:00Z", "open": 10.0, "high": 11.0, "low": 9.0, "close": 10.5, "volume": 100, "trade_count": 5},
        {"symbol": "AAPL", "timestamp": "2026-12-19T14:32:00Z", "open": 10.5, "high": 12.0, "low": 10.0, "close": 11.0, "volume": 80, "trade_count": 4},
        {"symbol": "MSFT", "timestamp": "2026-12-19T14:31:00Z", "open": 1, "high": 1, "low": 1, "close": 1, "volume": 1, "trade_count": 1}])
    theirs = pd.DataFrame([   # nến Alpaca gắn nhãn thời điểm BẮT ĐẦU: 14:30 tương ứng cửa sổ kết thúc 14:31
        {"symbol": "AAPL", "timestamp": "2026-12-19T14:30:00Z", "open": 10.0, "high": 11.004, "low": 9.0, "close": 10.5, "volume": 100, "trade_count": 5},
        {"symbol": "AAPL", "timestamp": "2026-12-19T14:31:00Z", "open": 10.5, "high": 12.0, "low": 10.0, "close": 11.0, "volume": 90, "trade_count": 4},
        {"symbol": "AAPL", "timestamp": "2026-12-19T14:40:00Z", "open": 1, "high": 1, "low": 1, "close": 1, "volume": 1, "trade_count": 1}])
    res = cc.compare_bars(ours, theirs, 60)
    assert res["matched_windows"] == 2 and res["only_ours"] == 1 and res["only_alpaca"] == 1
    assert res["fields"]["high"]["match_rate"] == 1.0            # lệch 0.004 nằm trong sai số 1 cent
    assert res["fields"]["volume"]["match_rate"] == 0.5          # một cửa sổ lệch volume 80 so với 90
    assert any("volume" in line for line in cc.render(res))


def test_crosscheck_trade_id_capture_rate():
    import pandas as pd
    cc = _load_script("crosscheck_alpaca_history")
    raw = pd.DataFrame({"symbol": ["AAPL"] * 4 + ["MSFT"], "trade_id": [1, 2, 4, 0, 9]})
    r = cc.compare_trade_ids(raw, {1, 2, 3, 4, 5}, "AAPL")
    assert r["captured"] == 3 and r["missed"] == 2 and r["extra_not_in_alpaca"] == 0 and r["capture_rate"] == 0.6


def test_drill_trades_expected_windows_and_comparison_logic():
    dr = _load_script("drill_redpanda_flink")
    base = dr.window_start_ms(1_800_000_000_000)
    trades = dr.build_trades(base)
    assert len(trades) == 6 * dr.TRADES_PER_WINDOW * 5 + 6 * 5                    # + giao dịch thứ hai cùng event_ms
    p1, p2 = dr.split_phases(trades, base)
    assert len(p1) + len(p2) == len(trades) and p1 and p2
    assert max(t["event_ms"] for t in p1) < min(t["event_ms"] for t in p2)
    exp = dr.expected_windows(trades, "r", base)
    assert len(exp) == 6 * 5                                                       # 6 cửa sổ x 5 mã, bỏ cửa sổ đẩy watermark
    same_ms = [t for t in trades if t["symbol"] == "AAPL" and t["event_ms"] == base + 50_000]
    assert len(same_ms) == 2 and same_ms[0]["trade_id"] < same_ms[1]["trade_id"]
    assert exp[("AAPL", base + 60_000)]["close"] == same_ms[1]["price"] == 109.99   # đóng cửa = giao dịch có trade_id lớn hơn

    from datetime import datetime, timezone

    def fmt(ms):
        return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S.000")

    def as_msg(key, r):
        return {"symbol": key[0], "data_source": "live", "run_id": "r", "run_count": 1, "window_start": fmt(key[1] - 60_000),
                "window_end": fmt(key[1]), "open_price": r["open"], "high_price": r["high"], "low_price": r["low"],
                "close_price": r["close"], "volume": r["volume"], "trade_count": r["trade_count"],
                "last_event_ms": r["last_event_ms"], "last_ingest_ms": r["last_event_ms"] + 5}

    msgs = [as_msg(k, r) for k, r in exp.items()]
    syms = dr.SYMBOLS
    ok = dr.compare(exp, msgs + msgs[:3], [], syms, "r")                           # 3 bản ghi lặp giống hệt (at-least-once)
    assert not ok["missing"] and not ok["mismatched"] and ok["duplicates_identical"] == 3 and ok["duplicates_different"] == 0
    assert dr.summarize_problems(ok) == [] and ok["total_messages"] == len(msgs) + 3
    bad = [dict(m) for m in msgs[1:]]
    bad[0]["trade_count"] += 1
    res = dr.compare(exp, bad, [], syms, "r")
    assert len(res["missing"]) == 1 and len(res["mismatched"]) == 1


def test_drill_compare_reports_every_anomalous_message_outside_expected_set():
    dr = _load_script("drill_redpanda_flink")
    from datetime import datetime, timezone
    base = dr.window_start_ms(1_800_000_000_000)
    exp = dr.expected_windows(dr.build_trades(base), "r", base)
    fmt = lambda ms: datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S.000")

    def msg(sym, end_ms, **kw):
        m = {"symbol": sym, "data_source": "live", "run_id": "r", "run_count": 1, "window_start": fmt(end_ms - 60_000),
             "window_end": fmt(end_ms), "open_price": 10.0, "high_price": 11.0, "low_price": 9.0, "close_price": 10.5,
             "volume": 5, "trade_count": 2, "last_event_ms": end_ms - 1, "last_ingest_ms": end_ms}
        m.update(kw)
        return m

    far = base + 40 * 60_000
    anomalies = [
        msg("AAPL", far),                                                    # cửa sổ NGOÀI tập kỳ vọng (cửa sổ đẩy watermark bị đóng)
        msg("GOOGL", base + 60_000),                                         # mã ngoài danh sách
        msg("AAPL", base + 60_000 + 7_000),                                  # lệch biên 60 giây
        msg("AAPL", base + 120_000, high_price=5.0),                         # OHLC bất nhất (high < open/close)
        msg("AAPL", base + 180_000, data_source="replay"),                   # sai nguồn gốc
        msg("MSFT", base + 240_000, run_id="khac"),                          # run_id lạ
        msg("NVDA", base + 300_000, run_count=2),                            # run_count bất thường
        {"symbol": "TSLA", "window_end": fmt(base + 360_000)},               # thiếu gần hết trường
    ]
    docs, bad = dr.parse_messages([json.dumps(m).encode() for m in anomalies] + [b"{khong phai json", b"[1,2]"])
    assert len(docs) == len(anomalies) and len(bad) == 2
    res = dr.compare(exp, docs, bad, dr.SYMBOLS, "r")
    assert [k for k, _ in res["unexpected_windows"] if k[0] == "AAPL" and k[1] == far]
    assert [x for x in res["foreign_symbols"] if x[0] == "GOOGL"]
    assert len(res["misaligned"]) >= 1 and len(res["wrong_provenance"]) == 3 and len(res["undecodable"]) == 2
    invalid_syms = {s for s, _, _ in res["invalid_messages"]}
    assert {"AAPL", "TSLA"} <= invalid_syms
    lines = " | ".join(dr.summarize_problems(res))
    for needle in ("NGOÀI tập kỳ vọng", "sai định dạng/OHLC", "lệch biên", "mã ngoài danh sách", "sai nguồn gốc", "không giải mã được"):
        assert needle in lines


def test_stock_data_dir_env_isolates_status_files(tmp_path):
    import subprocess, sys, os
    env = {**os.environ, "STOCK_DATA_DIR": str(tmp_path / "iso")}
    out = subprocess.run([sys.executable, "-c", "from modules.data_pipeline import config as c; print(c.FLINK_STATUS)"],
                         capture_output=True, text=True, cwd=ROOT_DIR, env=env).stdout.strip()
    assert out.startswith(str(tmp_path / "iso"))


# ------------------------------------------------------------------ gán nhãn tay: kappa, gộp, trang Streamlit
def test_cohen_kappa_and_merge_flow(tmp_path):
    import pandas as pd
    from modules.sentiment import gold_labeling as gl

    assert gl.cohen_kappa(["positive"] * 5 + ["negative"] * 5, ["positive"] * 5 + ["negative"] * 5) == 1.0
    assert gl.cohen_kappa(["positive", "negative"], ["negative", "positive"]) == -1.0
    assert gl.cohen_kappa([], []) != gl.cohen_kappa([], [])                      # NaN
    base = pd.DataFrame({"news_id": ["1", "2", "3", "4"], "symbol": ["AAPL"] * 4, "headline": list("abcd"), "summary": [""] * 4})
    pa, pb = tmp_path / "a.csv", tmp_path / "b.csv"
    base.assign(human_label=["positive", "negative", "neutral", "positive"]).to_csv(pa, index=False)
    base.assign(human_label=["positive", "negative", "positive", "positive"]).to_csv(pb, index=False)
    merged, st_ = gl.merge(pa, pb)
    assert st_["items_both"] == 4 and st_["disagreements"] == 1 and st_["agreement"] == 0.75
    gold, problems = gl.finalize(merged, None)
    assert gold is None and "1 mục bất đồng" in problems[0]
    resolved = pd.DataFrame({"news_id": ["3"], "symbol": ["AAPL"], "final_label": ["neutral"]})
    gold, problems = gl.finalize(merged, resolved)
    assert problems == [] and list(gold["human_label"]) == ["positive", "negative", "neutral", "positive"]
    assert gl.finalize(merged, pd.DataFrame({"news_id": ["3"], "symbol": ["AAPL"], "final_label": ["khong hop le"]}))[0] is None


def test_skip_items_are_excluded_and_meta_is_written(tmp_path, monkeypatch):
    import json as _json
    import pandas as pd
    from modules.sentiment import gold_labeling as gl

    base = pd.DataFrame({"news_id": list("1234"), "symbol": ["AAPL"] * 4, "headline": list("abcd"), "summary": [""] * 4})
    pa, pb = tmp_path / "a.csv", tmp_path / "b.csv"
    base.assign(human_label=["positive", "skip", "negative", "neutral"]).to_csv(pa, index=False)
    base.assign(human_label=["positive", "negative", "skip", "neutral"]).to_csv(pb, index=False)    # mỗi người skip một mục khác nhau
    merged, st_ = gl.merge(pa, pb)
    assert st_["items_both_raw"] == 4 and st_["skipped_by_either"] == 2 and st_["items_both"] == 2 and st_["agreement"] == 1.0
    gold, _ = gl.finalize(merged, None)
    assert [str(x) for x in gold["news_id"]] == ["1", "4"]
    monkeypatch.setattr(cfg, "GOLD_LABELED_CSV", tmp_path / "gold_labeled.csv")
    out = gl.write_meta(cfg.GOLD_LABELED_CSV, gold, st_, [str(pa), str(pb)])
    meta = _json.loads(out.read_text(encoding="utf-8"))
    assert out.name == "gold_labeled.meta.json" and meta["n"] == 2 and meta["skipped_by_either"] == 2
    assert meta["label_counts"] == {"positive": 1, "neutral": 1} and "văn bản" in meta["rule"]
    assert "nhìn biểu đồ giá" in gl.RULES_MD and "cảm xúc của chính văn bản" in gl.RULES_MD and "skip" in gl.ANNOTATION_LABELS and "skip" not in gl.LABELS


def test_labeling_page_saves_labels_and_hides_model_scores():
    import pandas as pd
    from streamlit.testing.v1 import AppTest
    from modules.sentiment import gold_labeling as gl

    pd.DataFrame({"news_id": ["n1", "n2"], "symbol": ["AAPL", "MSFT"], "headline": ["Apple beats estimates", "Microsoft recalls device"],
                  "summary": ["", ""], "human_label": ["", ""]}).to_csv(cfg.GOLD_TO_LABEL_CSV, index=False, encoding="utf-8-sig")
    at = AppTest.from_file(str(ROOT_DIR / "tools" / "gan_nhan_tin.py"), default_timeout=30).run()
    assert not at.exception
    at.text_input[0].set_value("Trang Test").run()
    assert "Apple beats estimates" in at.markdown[0].value or any("Apple beats" in m.value for m in at.markdown)
    assert not any(w in " ".join(m.value for m in at.markdown).lower() for w in ("score", "finbert", "lexicon"))
    at.radio[0].set_value("positive").run()
    at.button[0].click().run()
    assert gl.load_labels("Trang Test") == {("n1", "AAPL"): "positive"}
    assert any("KHÔNG phải tác động lên giá" in (e.label or "") for e in at.expander)     # quy tắc hiển thị sẵn trên trang
    at.radio[0].set_value("skip").run()                                                   # tin chỉ thuật lại giá -> không đánh giá được
    at.button[0].click().run()
    assert len(gl.load_labels("Trang Test")) == 2 and gl.load_labels("Trang Test")[("n2", "MSFT")] == "skip" and "xong" in at.success[0].value
