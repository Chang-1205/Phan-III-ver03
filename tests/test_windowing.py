import csv
import json
import sqlite3

import pytest

from modules.data_pipeline import config as cfg
from modules.data_pipeline.consumer import Writer, parse_ts_to_iso_z
from modules.data_pipeline.flink_job import build_sql
from modules.data_pipeline.producer import sync_stream_subscriptions
from modules.data_pipeline.windowing import aggregate, to_contract_row, window_bounds, write_contract_csv
from modules.sentiment import config as news_cfg
from modules.symbols import assert_experiment_symbols, configured_symbols, parse_symbols, save_symbols

T0 = 1_797_000_000_000 - (1_797_000_000_000 % 60_000)  # đầu một phút bất kỳ


def test_symbol_list_parser_supports_custom_count_and_validation():
    assert parse_symbols("aapl, MSFT, AAPL, BRK.B") == ["AAPL", "MSFT", "BRK.B"]
    with pytest.raises(ValueError, match="ít nhất một mã cổ phiếu"):
        parse_symbols(" , ")
    with pytest.raises(ValueError, match="Mã cổ phiếu không hợp lệ"):
        parse_symbols("AAPL,not a ticker")


def test_price_and_news_modules_use_same_symbol_configuration():
    assert cfg.SYMBOLS == news_cfg.SYMBOLS


def test_saving_symbols_preserves_other_environment_settings(tmp_path):
    env_path = tmp_path / ".env"
    env_path.write_text("ALPACA_API_KEY=keep-this\nSYMBOLS=AAPL\nNEWS_SOURCE=auto\n", encoding="utf-8")

    saved = save_symbols("msft, brk.b, MSFT", env_path)

    assert saved == ["MSFT", "BRK.B"]
    assert configured_symbols(env_path) == saved
    content = env_path.read_text(encoding="utf-8")
    assert "ALPACA_API_KEY=keep-this" in content
    assert "NEWS_SOURCE=auto" in content
    assert content.count("SYMBOLS=") == 1


def test_live_stream_subscription_changes_only_requested_symbols():
    class FakeStream:
        def __init__(self):
            self.added = []
            self.removed = []

        def subscribe_trades(self, handler, *symbols):
            self.added.extend(symbols)

        def unsubscribe_trades(self, *symbols):
            self.removed.extend(symbols)

    async def handler(_trade):
        pass

    stream = FakeStream()
    current = sync_stream_subscriptions(stream, handler, ["AAPL", "MSFT"], ["MSFT", "NVDA"])

    assert current == ["MSFT", "NVDA"]
    assert stream.added == ["NVDA"]
    assert stream.removed == ["AAPL"]


def trade(sym, offset_s, price, size):
    return {"symbol": sym, "event_ms": T0 + int(offset_s * 1000), "price": price, "size": size}


def test_window_bounds_aligned():
    s, e = window_bounds(T0 + 12_345, 60)
    assert s == T0 and e == T0 + 60_000


def test_ohlc_volume_and_close_by_event_time():
    # gửi lộn thứ tự: close phải theo thời gian sự kiện, không theo thứ tự đến
    trades = [trade("AAPL", 50, 101.0, 5), trade("AAPL", 1, 100.0, 10), trade("AAPL", 30, 99.0, 20)]
    (r,) = aggregate(trades, 60)
    assert (r["open"], r["high"], r["low"], r["close"]) == (100.0, 101.0, 99.0, 101.0)
    assert r["volume"] == 35 and r["trade_count"] == 3


def test_same_event_timestamp_uses_ingestion_time_as_tiebreaker():
    first = {**trade("AAPL", 10, 100.0, 1), "ingest_ms": T0 + 100}
    last = {**trade("AAPL", 10, 101.0, 1), "ingest_ms": T0 + 200}
    (result,) = aggregate([last, first])
    assert result["open"] == 100.0 and result["close"] == 101.0


def test_split_by_symbol_and_window():
    trades = [trade("AAPL", 10, 1, 1), trade("MSFT", 10, 2, 2), trade("AAPL", 70, 3, 3)]
    recs = aggregate(trades, 60)
    assert len(recs) == 3
    assert {(r["symbol"], r["window_end_ms"] - T0) for r in recs} == {("AAPL", 60_000), ("MSFT", 60_000), ("AAPL", 120_000)}


def test_producer_restart_inside_one_window_yields_one_row_with_all_trades():
    """Producer khởi động lại giữa cửa sổ: một dòng (symbol, window) chứa giao dịch của CẢ HAI lần chạy."""
    recs = aggregate([
        {**trade("AAPL", 10, 100.0, 1), "data_source": "live", "run_id": "live-1"},
        {**trade("AAPL", 20, 101.0, 2), "data_source": "live", "run_id": "live-2"},
    ])
    assert len(recs) == 1
    r = recs[0]
    assert r["trade_count"] == 2 and r["volume"] == 3 and r["open"] == 100.0 and r["close"] == 101.0
    assert r["run_id"] == "live-2" and r["run_count"] == 2          # run_id của giao dịch cuối; đánh dấu cửa sổ qua restart


def test_contract_row_has_price_columns_and_provenance():
    (r,) = aggregate([trade("NVDA", 5, 180.5, 100)], 60)
    row = to_contract_row(r)
    assert list(row) == cfg.CSV_COLUMNS
    assert row["timestamp"].endswith("Z") and "T" in row["timestamp"]
    assert row["price"] == "180.5" and row["volume"] == 100


def test_write_contract_csv_header(tmp_path):
    recs = aggregate([trade("TSLA", 5, 400.0, 3)], 60)
    p = tmp_path / "out.csv"
    write_contract_csv(recs, p)
    rows = list(csv.reader(open(p)))
    assert rows[0] == cfg.CSV_COLUMNS
    assert len(rows) == 2


def test_consumer_timestamp_parsing():
    assert parse_ts_to_iso_z("2026-12-14 14:31:00.000") == "2026-12-14T14:31:00Z"
    assert parse_ts_to_iso_z("2026-12-14T14:31:00Z") == "2026-12-14T14:31:00Z"


def test_flink_sql_uses_event_time_for_ohlc_and_carries_provenance():
    source, sink, insert = build_sql()
    assert "data_source STRING" in source and "run_id      STRING" in source
    assert "data_source    STRING" in sink and "run_id         STRING" in sink
    assert "ARRAY_SORT(ARRAY_AGG(CONCAT(" in insert
    assert "SPLIT_INDEX(ordered_trades[1], '~', 4)" in insert          # giá mở cửa: trường thứ 5 (sau event, trade_id, seq, ingest)
    assert "COALESCE(trade_id, 0)" in insert and "trade_id    BIGINT" in source and "seq         BIGINT" in source
    assert "WHERE symbol IS NOT NULL AND price > 0 AND size > 0" in insert
    assert "GROUP BY symbol, window_start, window_end" in insert        # run_id KHÔNG nằm trong khóa nhóm
    assert "COUNT(DISTINCT COALESCE(run_id, 'legacy')) AS run_count" in insert
    assert "run_count      BIGINT" in sink


def test_consumer_migrates_sqlite_and_persists_run_provenance(tmp_path, monkeypatch):
    db_path = tmp_path / "pipeline.db"
    csv_path = tmp_path / "prices.csv"
    with sqlite3.connect(db_path) as con:
        con.execute("""
            CREATE TABLE agg_prices (
                symbol TEXT NOT NULL, timestamp TEXT NOT NULL, price REAL, volume INTEGER,
                open REAL, high REAL, low REAL, trade_count INTEGER,
                last_event_ms INTEGER, last_ingest_ms INTEGER, written_ms INTEGER,
                PRIMARY KEY (symbol, timestamp)
            )
        """)
        con.execute(
            "INSERT INTO agg_prices (symbol, timestamp, price, volume) VALUES (?, ?, ?, ?)",
            ("AAPL", "2026-12-17T05:59:00Z", 120.0, 12),
        )
    monkeypatch.setattr(cfg, "SQLITE_PATH", db_path)
    monkeypatch.setattr(cfg, "PROCESSED_CSV", csv_path)

    writer = Writer()
    try:
        rec = {
            "symbol": "AAPL", "window_end": "2026-12-17 06:00:00.000",
            "close_price": 123.45, "volume": 30, "open_price": 122.0,
            "high_price": 124.0, "low_price": 121.5, "trade_count": 3,
            "last_event_ms": 1797487199000, "last_ingest_ms": 1797487199500,
            "data_source": "live", "run_id": "test-run",
        }
        assert writer.handle(rec)
        assert not writer.handle(rec)
        saved = writer.db.execute(
            "SELECT data_source, run_id, trade_count FROM agg_prices"
        ).fetchone()
        assert saved == ("legacy", "legacy", None)
        live_saved = writer.db.execute(
            "SELECT data_source, run_id, trade_count FROM agg_prices WHERE timestamp = ?",
            ("2026-12-17T06:00:00Z",),
        ).fetchone()
        assert live_saved == ("live", "test-run", 3)
        assert writer.status()["run_id"] == "test-run"
        assert not csv_path.exists()
    finally:
        writer.db.close()


def test_consumer_does_not_depend_on_csv_export(tmp_path, monkeypatch):
    monkeypatch.setattr(cfg, "SQLITE_PATH", tmp_path / "pipeline.db")
    monkeypatch.setattr(cfg, "PROCESSED_CSV", tmp_path / "prices.csv")
    writer = Writer()
    rec = {
        "symbol": "AAPL", "window_end": "2026-12-17T06:00:00Z",
        "close_price": 123.45, "volume": 30, "open_price": 122.0,
        "high_price": 124.0, "low_price": 121.5, "trade_count": 3,
    }
    try:
        assert writer.handle(rec)
        assert writer.db.execute("SELECT COUNT(*) FROM agg_prices").fetchone()[0] == 1
        assert not cfg.PROCESSED_CSV.exists()
    finally:
        writer.db.close()


def test_consumer_rejects_inconsistent_ohlc(tmp_path, monkeypatch):
    monkeypatch.setattr(cfg, "SQLITE_PATH", tmp_path / "pipeline.db")
    monkeypatch.setattr(cfg, "PROCESSED_CSV", tmp_path / "prices.csv")
    writer = Writer()
    try:
        with pytest.raises(ValueError, match="OHLC không nhất quán"):
            writer.handle({
                "symbol": "AAPL", "window_end": "2026-12-17T06:00:00Z",
                "close_price": 123.45, "volume": 30, "open_price": 122.0,
                "high_price": 124.0, "low_price": 123.5, "trade_count": 3,
            })
        assert writer.db.execute("SELECT COUNT(*) FROM agg_prices").fetchone()[0] == 0
    finally:
        writer.db.close()


def test_any_number_of_symbols_up_to_limit(tmp_path):
    env_path = tmp_path / ".env"
    for n in (1, 3, 5, 12, 30):
        value = ",".join(f"S{i}" for i in range(n))
        assert len(save_symbols(value, env_path)) == n
    with pytest.raises(ValueError):
        assert_experiment_symbols([f"S{i}" for i in range(31)])
    with pytest.raises(ValueError):
        assert_experiment_symbols([])


def test_consumer_is_idempotent_after_restart_and_logs_invalid(tmp_path):
    from modules.data_pipeline.consumer import record_invalid

    db = tmp_path / "p.db"
    rec = {"symbol": "AAPL", "window_end": "2026-12-14 14:31:00.000", "close_price": 10.0, "volume": 5,
           "open_price": 10.0, "high_price": 10.0, "low_price": 10.0, "trade_count": 1,
           "last_event_ms": 1, "last_ingest_ms": 2, "data_source": "live", "run_id": "r1"}
    assert Writer(db).handle(rec) is True
    restarted = Writer(db)             # mô phỏng chạy lại Consumer: seen nạp từ SQLite
    assert restarted.handle(rec) is False
    restarted.seen.clear()             # kể cả khi cache khử trùng mất, CSDL vẫn chặn ghi trùng
    assert restarted.handle(rec) is False
    with sqlite3.connect(db) as con:
        assert con.execute("SELECT COUNT(*) FROM agg_prices").fetchone()[0] == 1
    log_path = tmp_path / "invalid.jsonl"
    record_invalid(b"{bad json", "định dạng sai", log_path)
    assert "định dạng sai" in log_path.read_text(encoding="utf-8")


def test_late_data_report_counts_simulated_and_dropped_trades():
    import pandas as pd

    from modules.data_pipeline.evaluate_pipeline import late_data_report

    base = T0
    raw = pd.DataFrame([
        # cửa sổ [base, base+60s): 2 giao dịch đến đúng hạn
        {"symbol": "AAPL", "event_ms": base + 1_000, "price": 10, "size": 1, "ingest_ms": base + 1_100},
        {"symbol": "AAPL", "event_ms": base + 30_000, "price": 11, "size": 1, "ingest_ms": base + 30_100},
        # giao dịch cửa sổ sau kéo watermark vượt base+60s (event 70s - 5s = 65s)
        {"symbol": "AAPL", "event_ms": base + 70_000, "price": 12, "size": 1, "ingest_ms": base + 70_100},
        # giao dịch thuộc cửa sổ đầu nhưng đến sau: muộn quá watermark
        {"symbol": "AAPL", "event_ms": base + 45_000, "price": 13, "size": 1, "ingest_ms": base + 71_000},
    ])
    agg = pd.DataFrame([{"symbol": "AAPL", "window_end_ms": base + 60_000, "trade_count": 2}])
    rep = late_data_report(raw, agg, 60, 5)
    assert rep["simulated"]["late_after_watermark"] == 1
    assert rep["simulated"]["max_lateness_s"] == pytest.approx(25.0)
    assert rep["reconciliation"]["dropped_by_flink"] == 1
    assert rep["reconciliation"]["n_raw"] == 3


def test_flink_restore_is_refused_when_window_or_watermark_changes(tmp_path, monkeypatch):
    import json
    from modules.data_pipeline import flink_job as fj

    fp = fj.pipeline_fingerprint()
    (tmp_path / fj.FINGERPRINT_FILE).write_text(json.dumps(fp), encoding="utf-8")
    assert fj.check_restore_compatible(tmp_path, fp) == []
    monkeypatch.setattr(cfg, "WATERMARK_SECONDS", cfg.WATERMARK_SECONDS + 5)
    changed = fj.check_restore_compatible(tmp_path, fj.pipeline_fingerprint())
    assert any(c.startswith("watermark_seconds") for c in changed) and any(c.startswith("sql_sha256") for c in changed)
    monkeypatch.setattr(cfg, "WINDOW_SECONDS", 30)
    assert any(c.startswith("window_seconds") for c in fj.check_restore_compatible(tmp_path, fj.pipeline_fingerprint()))
    assert fj.check_restore_compatible(tmp_path / "none", fp) == []      # chưa có dấu vân tay: không chặn


def test_same_event_ms_is_ordered_by_trade_id_then_seq_not_by_arrival():
    base = {"symbol": "AAPL", "event_ms": 1_000, "size": 1}
    (r,) = aggregate([
        {**base, "price": 111.0, "trade_id": 900, "seq": 5, "ingest_ms": 5_000},
        {**base, "price": 112.0, "trade_id": 901, "seq": 6, "ingest_ms": 1_500},   # đến sớm hơn nhưng trade_id lớn hơn
    ], 60)
    assert r["close"] == 112.0 and r["open"] == 111.0
    (r2,) = aggregate([                                                            # không có trade_id: rơi về seq
        {**base, "price": 1.0, "seq": 2, "ingest_ms": 9}, {**base, "price": 2.0, "seq": 1, "ingest_ms": 1}], 60)
    assert r2["close"] == 1.0


def test_producer_sink_drops_reconnect_duplicates_and_numbers_trades(capsys):
    from modules.data_pipeline.producer import Sink

    sink = Sink(dry_run=True, log_raw=False)
    sink.mode = "live"
    sink.send("AAPL", 10.0, 1, 1_000, trade_id=7)
    sink.send("AAPL", 10.0, 1, 1_000, trade_id=7)       # Alpaca gửi lại sau khi kết nối lại
    sink.send("MSFT", 20.0, 1, 1_000, trade_id=7)       # cùng id nhưng khác mã: không phải trùng
    sink.send("AAPL", 11.0, 1, 1_001, trade_id=0)       # thiếu id: không khử trùng
    sink.send("AAPL", 11.0, 1, 1_001, trade_id=0)
    lines = [json.loads(x) for x in capsys.readouterr().out.splitlines() if x.startswith("{")]
    assert len(lines) == 4 and sink.duplicates_skipped == 1
    assert [x["seq"] for x in lines] == [1, 2, 3, 4] and lines[0]["trade_id"] == 7


# ------------------------------------------------------------------ khử trùng Producer: chỉ ghi nhớ SAU KHI Redpanda xác nhận
class _AckProducer:
    """Producer Kafka giả: giữ callback để test quyết định lúc nào xác nhận hoặc báo lỗi."""

    def __init__(self, fail_produce=None, buffer_full=0):
        self.pending, self.fail_produce, self.buffer_full, self.polls = [], fail_produce, buffer_full, 0

    def produce(self, topic, key=None, value=None, on_delivery=None):
        if self.fail_produce:
            raise self.fail_produce
        if self.buffer_full > 0:
            self.buffer_full -= 1
            raise BufferError("queue full")
        self.pending.append((json.loads(value), on_delivery))

    def poll(self, t):
        self.polls += 1

    def flush(self, t=None):
        return 0

    def resolve(self, ok=True):
        pending, self.pending = self.pending, []
        for doc, cb in pending:
            cb(None if ok else RuntimeError("broker down"), None)
        return [d for d, _ in pending]


def _live_sink(prod):
    from modules.data_pipeline.producer import Sink
    sink = Sink(dry_run=True, log_raw=False)
    sink.dry_run, sink._producer, sink.mode = False, prod, "live"
    return sink


def test_failed_delivery_does_not_burn_the_trade_id():
    prod = _AckProducer()
    sink = _live_sink(prod)
    sink.send("AAPL", 10.0, 1, 1_000, trade_id=7)
    prod.resolve(ok=False)                               # Redpanda KHÔNG nhận được giao dịch
    assert sink.errors == 1 and sink.acked == 0
    sink.send("AAPL", 10.0, 1, 1_000, trade_id=7)        # Alpaca gửi lại hoặc replay: phải được nhận
    assert sink.duplicates_skipped == 0 and len(prod.resolve(ok=True)) == 1 and sink.acked == 1


def test_trade_id_is_remembered_only_after_ack_and_in_flight_resend_is_dropped():
    prod = _AckProducer()
    sink = _live_sink(prod)
    sink.send("AAPL", 10.0, 1, 1_000, trade_id=7)
    sink.send("AAPL", 10.0, 1, 1_000, trade_id=7)        # trùng khi bản đầu còn chờ xác nhận
    assert sink.duplicates_skipped == 1 and len(prod.pending) == 1
    prod.resolve(ok=True)
    sink.send("AAPL", 10.0, 1, 1_000, trade_id=7)        # trùng sau khi đã xác nhận
    assert sink.duplicates_skipped == 2 and not prod.pending


def test_immediate_produce_failures_release_the_trade_id():
    from confluent_kafka import KafkaException, KafkaError

    for failure in (KafkaException(KafkaError(KafkaError._MSG_TIMED_OUT)), ValueError("msg too large")):
        prod = _AckProducer(fail_produce=failure)
        sink = _live_sink(prod)
        sink.send("AAPL", 10.0, 1, 1_000, trade_id=9)    # lỗi tức thời, không được làm sập callback websocket
        assert sink.errors == 1 and sink.sent == 0
        prod.fail_produce = None
        sink.send("AAPL", 10.0, 1, 1_000, trade_id=9)
        assert sink.duplicates_skipped == 0 and len(prod.pending) == 1


def test_buffer_error_is_retried_once_then_releases_id():
    prod = _AckProducer(buffer_full=1)
    sink = _live_sink(prod)
    sink.send("AAPL", 10.0, 1, 1_000, trade_id=11)       # BufferError lần đầu, lần thử lại thành công
    assert sink.errors == 0 and len(prod.pending) == 1 and prod.polls >= 1
    prod2 = _AckProducer(buffer_full=5)
    sink2 = _live_sink(prod2)
    sink2.send("AAPL", 10.0, 1, 1_000, trade_id=12)      # đầy kéo dài: bỏ, báo lỗi, nhả khóa
    assert sink2.errors == 1 and not prod2.pending
    prod2.buffer_full = 0
    sink2.send("AAPL", 10.0, 1, 1_000, trade_id=12)
    assert len(prod2.pending) == 1 and sink2.duplicates_skipped == 0


def test_raw_log_contains_only_acked_trades(tmp_path, monkeypatch):
    from modules.data_pipeline import config as acfg
    from modules.data_pipeline.producer import Sink

    prod = _AckProducer()
    sink = Sink(dry_run=True, log_raw=True)              # ghi vào thư mục tạm nhờ conftest
    sink.dry_run, sink._producer, sink.mode = False, prod, "live"
    sink.send("AAPL", 10.0, 1, 1_000, trade_id=1)
    sink.send("AAPL", 11.0, 1, 1_001, trade_id=2)
    doc1 = prod.pending[0]
    prod.pending = [doc1]
    prod.resolve(ok=True)                                # chỉ giao dịch 1 được xác nhận
    sink._raw_f.flush()
    lines = acfg.RAW_LOG_CSV.read_text(encoding="utf-8").splitlines()
    assert lines[0].split(",") == acfg.RAW_LOG_COLUMNS and len(lines) == 2 and lines[1].startswith("AAPL,1000,10.0")


# ------------------------------------------------------------------ khử trùng xuyên qua khởi động lại, bộ nhớ có biên
def test_dedup_survives_producer_restart_via_ack_store():
    from modules.data_pipeline import config as acfg
    from modules.data_pipeline.producer import Sink

    now = acfg.utc_now_ms()
    prod = _AckProducer()
    first = Sink(dry_run=True, log_raw=True)
    first.dry_run, first._producer, first.mode = False, prod, "live"
    first.send("AAPL", 10.0, 1, now - 1_000, trade_id=501)
    first.send("AAPL", 11.0, 1, now - 900, trade_id=502)             # sẽ KHÔNG được xác nhận
    prod.pending = prod.pending[:1]
    prod.resolve(ok=True)                                            # chỉ 501 được xác nhận
    first.close()                                                    # đóng như kết thúc bình thường (flush kho xác nhận)

    second = Sink(dry_run=True, log_raw=True)                        # "khởi động lại": nạp lại từ bảng producer_trade_acks
    second.dry_run, second._producer, second.mode = False, _AckProducer(), "live"
    assert second.preloaded_ids == 1
    second.send("AAPL", 10.0, 1, now - 1_000, trade_id=501)          # đã xác nhận ở lần chạy trước: bỏ
    second.send("AAPL", 11.0, 1, now - 900, trade_id=502)            # chưa từng được xác nhận: phải nhận
    assert second.duplicates_skipped == 1 and len(second._producer.pending) == 1


def test_dedup_memory_is_bounded_by_event_time_horizon(monkeypatch):
    from modules.data_pipeline import config as acfg

    monkeypatch.setattr(acfg, "TRADE_ID_DEDUP_SECONDS", 60)
    prod = _AckProducer()
    sink = _live_sink(prod)
    t0 = 1_800_000_000_000
    for i in range(1, 301):                                          # 300 giao dịch, mỗi giao dịch cách nhau 1 giây
        sink.send("AAPL", 10.0, 1, t0 + i * 1_000, trade_id=i)
        prod.resolve(ok=True)
    assert len(sink._recent_ids) <= 62                               # chỉ nhớ ~60 giây gần nhất, không phụ thuộc số giao dịch
    sink.send("AAPL", 10.0, 1, t0 + 300_000, trade_id=300)           # gần đây: vẫn bị coi là trùng
    assert sink.duplicates_skipped == 1
    sink.send("AAPL", 10.0, 1, t0 + 2_000, trade_id=2)               # cũ hơn khoảng nhớ: Flink cũng loại vì quá muộn
    assert sink.duplicates_skipped == 1 and len(prod.pending) == 1


def test_recent_ids_evict_by_event_time_not_insertion_order():
    """Giao dịch đến MUỘN (chèn sau, event_ms cũ) phải hết hạn đúng lúc và khi chạm trần thì ID cũ nhất theo event_ms bị loại trước."""
    from modules.data_pipeline.trade_dedup import RecentTradeIds

    r = RecentTradeIds(horizon_ms=60_000, max_size=1_000)
    r.add(("A", 1), 100_000)                                         # giao dịch mới trước
    r.add(("A", 2), 30_000)                                          # giao dịch đến muộn: event_ms cũ hơn mốc 100_000 - 60_000 = 40_000
    assert ("A", 2) not in r and ("A", 1) in r                       # OrderedDict cũ sẽ GIỮ ("A", 2) vì phần tử đầu (A,1) chưa hết hạn
    r.add(("A", 3), 50_000)                                          # muộn nhưng còn trong khoảng nhớ: được giữ
    assert ("A", 3) in r and len(r) == 2

    cap = RecentTradeIds(horizon_ms=10_000_000, max_size=2)
    cap.add(("B", 1), 500_000)
    cap.add(("B", 2), 100_000)                                       # cũ nhất theo event_ms nhưng chèn sau
    cap.add(("B", 3), 600_000)                                       # vượt trần: phải loại event_ms=100_000, không loại 500_000
    assert ("B", 2) not in cap and ("B", 1) in cap and ("B", 3) in cap and len(cap) == 2
    assert cap.oldest_event_ms() == 500_000
    cap.add(("B", 1), 1)                                             # thêm trùng khóa không làm hỏng heap
    assert len(cap) == 2


def test_recent_ids_survive_many_random_operations_consistently():
    import random
    from modules.data_pipeline.trade_dedup import RecentTradeIds

    rng = random.Random(7)
    r = RecentTradeIds(horizon_ms=5_000, max_size=40)
    newest, truth = 0, {}
    for i in range(3_000):
        ev = rng.randint(0, 100_000) if rng.random() < 0.3 else newest + rng.randint(0, 50)   # 30% giao dịch đến muộn
        newest = max(newest, ev)
        r.add(("S", i), ev)
        truth[("S", i)] = ev
        assert len(r) <= 40
    keep = {k for k in r._events}
    cutoff = r.newest_event_ms - 5_000
    assert all(truth[k] >= cutoff for k in keep)                     # mọi ID đang giữ đều còn trong khoảng nhớ
    assert len(r._heap) <= len(keep) + 3_000                         # heap không rò vô hạn (mục lỗi thời bị bỏ dần)


def test_ack_store_primary_key_batching_and_crash_safety(tmp_path):
    import sqlite3
    from modules.data_pipeline.trade_dedup import AckStore

    path = tmp_path / "acks.db"
    store = AckStore(path, batch=3, interval_s=3600)
    store.add("AAPL", 1, 1_000, 1_001)
    store.add("AAPL", 1, 1_000, 1_002)                               # cùng khóa: bị bỏ (INSERT OR IGNORE)
    store.add("AAPL", 0, 1_000, 1_003)                               # trade_id = 0 không có khóa: không lưu
    assert store.pending() == 2                                      # chưa đủ lô, chưa ghi xuống SQLite
    with sqlite3.connect(path) as con:
        assert con.execute("SELECT COUNT(*) FROM producer_trade_acks").fetchone()[0] == 0
    store.add("MSFT", 7, 2_000, 2_001)                               # đủ lô (3) -> ghi nguyên tử
    assert store.pending() == 0
    with sqlite3.connect(path) as con:
        rows = con.execute("SELECT symbol, trade_id, event_ms, acked_at FROM producer_trade_acks ORDER BY symbol").fetchall()
        assert rows == [("AAPL", 1, 1_000, 1_001), ("MSFT", 7, 2_000, 2_001)]
        assert [c[1] for c in con.execute("PRAGMA table_info(producer_trade_acks)")] == ["symbol", "trade_id", "event_ms", "acked_at"]
    # "kill" đột ngột: không close(); lô đã ghi vẫn nguyên vẹn khi mở lại
    store.add("TSLA", 9, 3_000, 3_001)                               # nằm trong bộ đệm, CHƯA ghi: mất khi bị kill (giới hạn đã ghi trong docstring)
    reopened = AckStore(path)
    assert [(s, t) for s, t, _ in reopened.load_recent(0)] == [("AAPL", 1), ("MSFT", 7)]
    assert reopened.load_recent(1_500) == [("MSFT", 7, 2_000)]
    assert reopened.prune(1_500) == 1 and reopened.count() == 1
    reopened.close()
    store.close()                                                    # close() cuối cùng mới ghi nốt lô còn lại
    assert AckStore(path).count() == 2


def test_raw_trades_loader_tolerates_truncated_last_line(tmp_path):
    from modules.data_pipeline import config as acfg
    from modules.data_pipeline.evaluate_pipeline import load_raw

    header = ",".join(acfg.RAW_LOG_COLUMNS)
    acfg.RAW_LOG_CSV.write_text(header + "\nAAPL,1000,10.0,1,1005,live,r1,7,1\nAAPL,1001,10.5,2,10", encoding="utf-8")   # dòng cuối bị cắt do kill
    for source in ("live", None):                                    # kể cả khi không lọc theo nguồn, dòng cụt vẫn bị loại
        df = load_raw(None, None, source)
        assert len(df) == 1 and int(df.iloc[0]["trade_id"]) == 7


def test_report_flags_duplicate_trade_ids_in_raw_log():
    import pandas as pd
    from modules.data_pipeline.evaluate_pipeline import provenance_summary

    raw = pd.DataFrame({"symbol": ["AAPL", "AAPL", "AAPL", "MSFT"], "trade_id": [7, 7, 8, 7], "run_id": ["r1"] * 4})
    assert provenance_summary(raw, pd.DataFrame())["duplicate_trade_ids"] == 1     # chỉ (AAPL, 7) lặp
    assert provenance_summary(raw.iloc[[0, 2, 3]], pd.DataFrame())["duplicate_trade_ids"] == 0


# ------------------------------------------------------------------ AckStore: xử lý lỗi, không bao giờ làm sập Producer
class _FlakyDb:
    """Bọc kết nối SQLite thật; khi fail=True thì ghi lô báo lỗi như đĩa đầy."""

    def __init__(self, real):
        self.real, self.fail = real, True

    def __enter__(self):
        return self.real.__enter__()

    def __exit__(self, *exc):
        return self.real.__exit__(*exc)

    def executemany(self, *args):
        if self.fail:
            raise __import__("sqlite3").OperationalError("database or disk is full")
        return self.real.executemany(*args)

    def __getattr__(self, name):
        return getattr(self.real, name)


def test_ack_store_keeps_buffer_on_write_failure_then_recovers(tmp_path):
    import sqlite3
    from modules.data_pipeline.trade_dedup import AckStore

    store = AckStore(tmp_path / "a.db", batch=2, interval_s=3600)
    flaky = _FlakyDb(store._db)
    store._db = flaky
    for i in range(1, 5):
        store.add("AAPL", i, 1_000 + i, 2_000 + i)                    # không được ném lỗi dù ghi thất bại
    st = store.status()
    assert st["state"] == "degraded" and st["flush_failures"] >= 1 and st["pending"] == 4 and "disk is full" in st["last_error"]
    failures = st["flush_failures"]
    store.add("AAPL", 5, 1_005, 2_005)                                # trong thời gian chờ thử lại: không đập vào đĩa liên tục
    assert store.status()["flush_failures"] == failures
    flaky.fail = False
    store._retry_after = 0.0                                          # mô phỏng hết thời gian chờ
    assert store.flush() is True
    st = store.status()
    assert st["state"] == "ok" and st["pending"] == 0 and st["last_error"] is None and st["dropped"] == 0
    with sqlite3.connect(tmp_path / "a.db") as con:
        assert [r[0] for r in con.execute("SELECT trade_id FROM producer_trade_acks ORDER BY trade_id")] == [1, 2, 3, 4, 5]   # không mất bản ghi nào
    store.close()


def test_ack_store_buffer_cap_drops_oldest_and_counts(tmp_path):
    from modules.data_pipeline.trade_dedup import AckStore

    store = AckStore(tmp_path / "a.db", batch=1, interval_s=3600, max_buffer=5)
    flaky = _FlakyDb(store._db)
    store._db = flaky
    for i in range(1, 21):
        store.add("AAPL", i, 1_000 + i, 2_000 + i)
    st = store.status()
    assert st["pending"] == 5 and st["dropped"] == 15                 # bộ nhớ có trần; bỏ bản ghi cũ trước
    assert [row[1] for row in store._buffer] == [16, 17, 18, 19, 20]
    flaky.fail, store._retry_after = False, 0.0
    store.close()


def test_ack_store_quarantines_corrupt_file_and_creates_fresh_store(tmp_path):
    from modules.data_pipeline.trade_dedup import AckStore

    path = tmp_path / "producer_acks.db"
    path.write_bytes(b"day khong phai la file SQLite " * 200)
    store = AckStore.open_resilient(path)
    st = store.status()
    assert st["state"] == "ok" and st["quarantined_to"] and ".corrupt-" in st["quarantined_to"]
    assert (tmp_path / st["quarantined_to"].split("/")[-1].split("\\\\")[-1]).exists()
    store.add("AAPL", 1, 1_000, 2_000)
    assert store.count() == 1
    store.close()


def test_ack_store_disabled_when_location_unusable_and_never_raises(tmp_path):
    from modules.data_pipeline.trade_dedup import AckStore

    blocker = tmp_path / "la_mot_file"
    blocker.write_text("x")
    store = AckStore.open_resilient(blocker / "sub" / "acks.db")        # thư mục cha là một file: không tạo được
    assert store.state == "disabled" and store.last_error
    store.add("AAPL", 1, 1_000, 2_000)
    assert store.flush() is False and store.load_recent(0) == [] and store.prune(10) == 0 and store.count() == 0
    assert store.pending() == 0 and store.status()["state"] == "disabled"
    store.close()


def test_sink_keeps_streaming_when_ack_store_is_disabled_or_failing(tmp_path, monkeypatch):
    from modules.data_pipeline import config as acfg
    from modules.data_pipeline.producer import Sink

    blocker = tmp_path / "la_mot_file"
    blocker.write_text("x")
    monkeypatch.setattr(acfg, "PRODUCER_ACK_DB", blocker / "sub" / "acks.db")
    prod = _AckProducer()
    sink = Sink(dry_run=True, log_raw=True)
    sink.dry_run, sink._producer, sink.mode = False, prod, "live"
    assert sink._acks.state == "disabled" and sink.preloaded_ids == 0
    sink.send("AAPL", 10.0, 1, 1_000, trade_id=1)
    prod.resolve(ok=True)
    sink.send("AAPL", 10.0, 1, 1_000, trade_id=1)                       # khử trùng trong bộ nhớ vẫn hoạt động
    assert sink.acked == 1 and sink.duplicates_skipped == 1
    assert sink.status_payload()["ack_store"]["state"] == "disabled"
    # lỗi bất ngờ trong kho không được nổi ra ở delivery callback (sẽ làm sập poll()/luồng websocket)
    sink._acks.add = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("bất ngờ"))
    sink.send("AAPL", 11.0, 1, 1_001, trade_id=2)
    prod.resolve(ok=True)
    assert sink.acked == 2 and sink.errors == 0
    # đĩa đầy khi ghi raw_trades.csv: không làm sập luồng, chỉ đếm lỗi
    class FullDisk:
        def writerow(self, row):
            raise OSError(28, "No space left on device")
    sink._raw_w = FullDisk()
    sink.send("AAPL", 12.0, 1, 1_002, trade_id=3)
    prod.resolve(ok=True)
    assert sink.acked == 3 and sink.raw_log_errors == 1 and sink.status_payload()["raw_log_errors"] == 1
