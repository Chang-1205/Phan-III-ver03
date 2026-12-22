"""Job PyFlink: stock.raw -> Tumbling Window 1 phút theo từng mã -> stock.agg.1m

Luồng xử lý:
  Redpanda (stock.raw, nhiều partition)
    -> Flink Source (JSON, event time + watermark)
    -> TUMBLE(event_time, 1 phút) GROUP BY symbol
    -> OPEN/HIGH/LOW/CLOSE, SUM(volume), COUNT
    -> Redpanda (stock.agg.1m)

Yêu cầu:
  - Python 3.9-3.12, Java 17 hoặc 21, `pip install apache-flink==2.3.1`
  - File JAR connector Kafka khớp phiên bản Flink, trỏ qua biến FLINK_KAFKA_JAR
    (tải flink-sql-connector-kafka-<phiên bản>.jar từ Maven Central)

Chạy: python -m modules.data_pipeline.flink_job [--fresh]
Dùng mini-cluster nhúng của PyFlink, không cần dựng cluster riêng.

Checkpoint và phục hồi (P0):
  - Checkpoint EXACTLY_ONCE định kỳ (FLINK_CHECKPOINT_INTERVAL_MS, mặc định 10 giây) ghi vào
    FLINK_CHECKPOINT_DIR (mặc định data/stock/flink_checkpoints), giữ lại khi job bị hủy.
  - Lỗi trong lúc chạy: chiến lược khởi động lại fixed-delay tự khôi phục từ checkpoint gần nhất.
  - Tắt hẳn tiến trình rồi chạy lại: job tự tìm checkpoint hoàn tất mới nhất (thư mục chk-N có _metadata)
    và khôi phục offset Kafka + trạng thái cửa sổ từ đó (execution.state-recovery.path). Dùng --fresh để bỏ qua.
  - Sink Kafka là at-least-once; Consumer khử trùng theo (symbol, timestamp) nên kết quả cuối không trùng.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import shutil
import sys
import threading
from pathlib import Path

from modules.data_pipeline import config as cfg
from modules.logging_utils import log_error, setup_logging
from modules.symbols import assert_experiment_symbols

log = logging.getLogger("flink_job")


def build_sql() -> tuple[str, str, str]:
    window = cfg.WINDOW_SECONDS
    wm = cfg.WATERMARK_SECONDS
    # Encode timestamps as fixed-width sortable keys; this Flink build does not provide MIN_BY/MAX_BY.
    ordered_trades = (
        "ARRAY_SORT(ARRAY_AGG(CONCAT("
        "LPAD(CAST(event_ms AS STRING), 20, '0'), '~', "
        "LPAD(CAST(COALESCE(trade_id, 0) AS STRING), 20, '0'), '~', "
        "LPAD(CAST(COALESCE(seq, 0) AS STRING), 20, '0'), '~', "
        "LPAD(CAST(ingest_ms AS STRING), 20, '0'), '~', CAST(price AS STRING), '~', "
        "COALESCE(run_id, 'legacy'), '~', COALESCE(data_source, 'legacy'))))"
    )

    source_ddl = f"""
    CREATE TABLE raw_trades (
        symbol     STRING,
        price      DOUBLE,
        size       BIGINT,
        event_ms   BIGINT,
        ingest_ms  BIGINT,
        data_source STRING,
        run_id      STRING,
        trade_id    BIGINT,
        seq         BIGINT,
        event_time AS TO_TIMESTAMP_LTZ(event_ms, 3),
        WATERMARK FOR event_time AS event_time - INTERVAL '{wm}' SECOND
    ) WITH (
        'connector' = 'kafka',
        'topic' = '{cfg.TOPIC_RAW}',
        'properties.bootstrap.servers' = '{cfg.KAFKA_BOOTSTRAP}',
        'properties.group.id' = 'flink-stock-agg',
        'scan.startup.mode' = 'latest-offset',
        'format' = 'json',
        'json.ignore-parse-errors' = 'true'
    )
    """

    sink_ddl = f"""
    CREATE TABLE agg_prices (
        symbol         STRING,
        data_source    STRING,
        run_id         STRING,
        run_count      BIGINT,
        window_start   STRING,
        window_end     STRING,
        open_price     DOUBLE,
        high_price     DOUBLE,
        low_price      DOUBLE,
        close_price    DOUBLE,
        volume         BIGINT,
        trade_count    BIGINT,
        last_event_ms  BIGINT,
        last_ingest_ms BIGINT
    ) WITH (
        'connector' = 'kafka',
        'topic' = '{cfg.TOPIC_AGG}',
        'properties.bootstrap.servers' = '{cfg.KAFKA_BOOTSTRAP}',
        'sink.delivery-guarantee' = 'at-least-once',
        'format' = 'json'
    )
    """

    # Window TVF: TUMBLE trả về window_start/window_end, đầu ra append-only nên ghi thẳng vào Kafka.
    # Khóa nhóm CHỈ gồm (symbol, cửa sổ): run_id/data_source không nằm trong khóa, nếu không Producer khởi động lại
    # giữa một cửa sổ sẽ tạo hai dòng cùng (symbol, window_end) và Consumer chỉ giữ dòng đến trước (mất dữ liệu).
    # run_id/data_source của dòng kết quả là của giao dịch cuối cửa sổ; run_count = số run_id khác nhau trong cửa sổ.
    insert_sql = f"""
    INSERT INTO agg_prices
    WITH windowed AS (
        SELECT
            symbol,
            window_start,
            window_end,
            {ordered_trades} AS ordered_trades,
            MAX(price) AS high_price,
            MIN(price) AS low_price,
            SUM(size) AS volume,
            COUNT(*) AS trade_count,
            COUNT(DISTINCT COALESCE(run_id, 'legacy')) AS run_count
        FROM TABLE(
            TUMBLE(TABLE raw_trades, DESCRIPTOR(event_time), INTERVAL '{window}' SECOND)
        )
        WHERE symbol IS NOT NULL AND price > 0 AND size > 0
          AND event_ms IS NOT NULL AND ingest_ms IS NOT NULL
        GROUP BY symbol, window_start, window_end
    )
    SELECT
        symbol,
        SPLIT_INDEX(ordered_trades[CARDINALITY(ordered_trades)], '~', 6) AS data_source,
        SPLIT_INDEX(ordered_trades[CARDINALITY(ordered_trades)], '~', 5) AS run_id,
        run_count,
        CAST(window_start AS STRING),
        CAST(window_end AS STRING),
        CAST(SPLIT_INDEX(ordered_trades[1], '~', 4) AS DOUBLE),
        high_price,
        low_price,
        CAST(SPLIT_INDEX(ordered_trades[CARDINALITY(ordered_trades)], '~', 4) AS DOUBLE),
        volume,
        trade_count,
        CAST(SPLIT_INDEX(ordered_trades[CARDINALITY(ordered_trades)], '~', 0) AS BIGINT),
        CAST(SPLIT_INDEX(ordered_trades[CARDINALITY(ordered_trades)], '~', 3) AS BIGINT)
    FROM windowed
    """
    return source_ddl, sink_ddl, insert_sql


FINGERPRINT_FILE = "pipeline_fingerprint.json"


def pipeline_fingerprint() -> dict:
    """Dấu vân tay của pipeline: mọi thứ mà việc thay đổi sẽ làm checkpoint cũ không còn khớp với job mới."""
    source_ddl, sink_ddl, insert_sql = build_sql()
    sql_text = "\n".join(" ".join(part.split()) for part in (source_ddl, sink_ddl, insert_sql))
    try:
        from importlib.metadata import version
        flink_version = version("apache-flink")
    except Exception:  # noqa: BLE001
        flink_version = "unknown"
    return {
        "window_seconds": cfg.WINDOW_SECONDS,
        "watermark_seconds": cfg.WATERMARK_SECONDS,
        "topic_raw": cfg.TOPIC_RAW,
        "topic_agg": cfg.TOPIC_AGG,
        "flink_version": flink_version,
        "sql_sha256": hashlib.sha256(sql_text.encode("utf-8")).hexdigest(),
    }


def fingerprint_diff(old: dict, new: dict) -> list[str]:
    return [f"{k}: {old.get(k)!r} -> {new.get(k)!r}" for k in sorted(set(old) | set(new)) if old.get(k) != new.get(k)]


def check_restore_compatible(checkpoint_dir: Path, new: dict) -> list[str]:
    """Danh sách khác biệt giữa pipeline hiện tại và pipeline đã tạo checkpoint (rỗng = khôi phục an toàn)."""
    f = checkpoint_dir / FINGERPRINT_FILE
    if not f.is_file():
        return []                                    # checkpoint từ phiên bản cũ chưa ghi dấu vân tay: không chặn
    try:
        return fingerprint_diff(json.loads(f.read_text(encoding="utf-8")), new)
    except (OSError, json.JSONDecodeError):
        return ["pipeline_fingerprint.json không đọc được"]


def latest_checkpoint(checkpoint_dir: Path) -> Path | None:
    """Tìm thư mục checkpoint hoàn tất mới nhất: <dir>/<job-id>/chk-<N> có file _metadata.

    Checkpoint dở dang (không có _metadata) bị bỏ qua. Trả về None nếu chưa có checkpoint nào.
    """
    best: tuple[float, int, Path] | None = None
    if not checkpoint_dir.exists():
        return None
    for chk in checkpoint_dir.glob("*/chk-*"):
        meta = chk / "_metadata"
        if not meta.is_file():
            continue
        try:
            number = int(chk.name.split("-", 1)[1])
        except (IndexError, ValueError):
            continue
        key = (meta.stat().st_mtime, number, chk)
        if best is None or key[:2] > best[:2]:
            best = key
    return best[2] if best else None


def configure_checkpointing(conf, restore_from: Path | None) -> None:
    """Bật checkpoint, giữ checkpoint khi hủy job, tự khởi động lại khi lỗi và (tuỳ chọn) khôi phục."""
    cfg.FLINK_CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)
    ckpt_uri = cfg.FLINK_CHECKPOINT_DIR.resolve().as_uri()
    conf.set("execution.checkpointing.interval", f"{cfg.FLINK_CHECKPOINT_INTERVAL_MS} ms")
    conf.set("execution.checkpointing.mode", "EXACTLY_ONCE")
    conf.set("execution.checkpointing.timeout", "2 min")
    conf.set("execution.checkpointing.min-pause", "2 s")
    conf.set("execution.checkpointing.tolerable-failed-checkpoints", "3")
    conf.set("execution.checkpointing.externalized-checkpoint-retention", "RETAIN_ON_CANCELLATION")
    # Khóa theo Flink 2.3 (đã đối chiếu với StateBackendOptions/CheckpointingOptions/StateRecoveryOptions trong
    # flink-dist-2.3.1.jar); các khóa cũ state.backend, state.checkpoints.dir, state.checkpoints.num-retained,
    # execution.savepoint.path chỉ còn là tên cũ (deprecated) nên không dùng nữa.
    conf.set("state.backend.type", "hashmap")
    conf.set("execution.checkpointing.dir", ckpt_uri)
    conf.set("execution.checkpointing.num-retained", str(cfg.FLINK_CHECKPOINTS_RETAINED))
    conf.set("restart-strategy.type", "fixed-delay")
    conf.set("restart-strategy.fixed-delay.attempts", str(cfg.FLINK_RESTART_ATTEMPTS))
    conf.set("restart-strategy.fixed-delay.delay", f"{cfg.FLINK_RESTART_DELAY_S} s")
    if restore_from is not None:
        conf.set("execution.state-recovery.path", restore_from.resolve().as_uri())
        # NO_CLAIM: checkpoint cũ không bị Flink xóa/chiếm quyền; checkpoint đầu tiên của lần chạy mới là bản đầy đủ.
        conf.set("execution.state-recovery.claim-mode", "NO_CLAIM")


def main() -> None:
    ap = argparse.ArgumentParser(description="PyFlink job: stock.raw -> tumbling window -> stock.agg.1m")
    ap.add_argument("--fresh", action="store_true",
                    help="Bỏ qua checkpoint cũ (xóa thư mục checkpoint) và chạy job mới hoàn toàn")
    args = ap.parse_args()
    setup_logging()
    try:
        assert_experiment_symbols()
    except ValueError as exc:
        log_error(log, "E-S001", "%s", exc)
        sys.exit(2)

    state = "starting"
    started_ms = None
    restored_from: str | None = None

    def write_status(running: bool) -> None:
        cfg.write_status(cfg.FLINK_STATUS, {
            "running": running,
            "state": state,
            "updated_ms": cfg.utc_now_ms(),
            "started_ms": started_ms,
            "window_seconds": cfg.WINDOW_SECONDS,
            "watermark_seconds": cfg.WATERMARK_SECONDS,
            "parallelism": cfg.FLINK_PARALLELISM,
            "checkpoint_interval_ms": cfg.FLINK_CHECKPOINT_INTERVAL_MS,
            "checkpoint_dir": str(cfg.FLINK_CHECKPOINT_DIR),
            "restored_from": restored_from,
            "latest_checkpoint": str(latest_checkpoint(cfg.FLINK_CHECKPOINT_DIR) or ""),
        })

    write_status(False)
    try:
        from pyflink.table import EnvironmentSettings, TableEnvironment
    except ImportError:
        state = "failed"
        write_status(False)
        log_error(log, "E-A301", "Chưa cài PyFlink: pip install apache-flink (Python 3.9-3.12, Java 17 hoặc 21)")
        sys.exit(1)

    jar = Path(cfg.FLINK_KAFKA_JAR)
    if not jar.exists():
        state = "failed"
        write_status(False)
        log_error(log, "E-A301", "Không thấy JAR Kafka connector: %s (đặt FLINK_KAFKA_JAR trong .env)", jar)
        sys.exit(1)

    heartbeat_stop = threading.Event()
    heartbeat_thread = None
    try:
        t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
        conf = t_env.get_config()
        conf.set("pipeline.jars", jar.resolve().as_uri())
        conf.set("parallelism.default", str(cfg.FLINK_PARALLELISM))
        # Cửa sổ căn theo UTC để window_end khớp với cột timestamp (UTC) của hợp đồng dữ liệu
        conf.set("table.local-time-zone", "UTC")
        # Partition không có dữ liệu không được chặn watermark khi danh sách mã phân tán qua các partition.
        conf.set("table.exec.source.idle-timeout", "10 s")

        if args.fresh and cfg.FLINK_CHECKPOINT_DIR.exists():
            shutil.rmtree(cfg.FLINK_CHECKPOINT_DIR, ignore_errors=True)
            log.info("--fresh: đã xóa checkpoint cũ trong %s", cfg.FLINK_CHECKPOINT_DIR)
        restore_from = None if args.fresh else latest_checkpoint(cfg.FLINK_CHECKPOINT_DIR)
        fingerprint = pipeline_fingerprint()
        if restore_from is not None:
            changes = check_restore_compatible(cfg.FLINK_CHECKPOINT_DIR, fingerprint)
            if changes:
                log_error(log, "E-A302", "Pipeline đã thay đổi so với lúc tạo checkpoint: %s. Khôi phục sẽ sai hoặc thất bại; "
                          "chạy lại với --fresh để bỏ checkpoint cũ (sẽ mất trạng thái cửa sổ đang mở).", "; ".join(changes))
                sys.exit(3)
        cfg.FLINK_CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)
        (cfg.FLINK_CHECKPOINT_DIR / FINGERPRINT_FILE).write_text(json.dumps(fingerprint, indent=2), encoding="utf-8")
        configure_checkpointing(conf, restore_from)
        if restore_from is not None:
            restored_from = str(restore_from)
            log.info("Khôi phục job từ checkpoint %s (offset Kafka và trạng thái cửa sổ)", restore_from)
        else:
            log.info("Không có checkpoint hợp lệ; chạy job mới (scan.startup.mode=latest-offset)")

        source_ddl, sink_ddl, insert_sql = build_sql()
        t_env.execute_sql(source_ddl)
        t_env.execute_sql(sink_ddl)
        log.info("Khởi chạy job: cửa sổ %ss, watermark %ss, song song %s, checkpoint mỗi %s ms",
                 cfg.WINDOW_SECONDS, cfg.WATERMARK_SECONDS, cfg.FLINK_PARALLELISM,
                 cfg.FLINK_CHECKPOINT_INTERVAL_MS)
        result = t_env.execute_sql(insert_sql)
        state = "running"
        started_ms = cfg.utc_now_ms()
        write_status(True)

        def heartbeat() -> None:
            while not heartbeat_stop.wait(5):
                write_status(True)

        heartbeat_thread = threading.Thread(target=heartbeat, name="flink-status-heartbeat", daemon=True)
        heartbeat_thread.start()
        result.wait()
        state = "completed"
    except KeyboardInterrupt:
        state = "stopped"
        raise
    except Exception:
        state = "failed"
        raise
    finally:
        heartbeat_stop.set()
        if heartbeat_thread is not None:
            heartbeat_thread.join()
        write_status(False)


if __name__ == "__main__":
    os.environ.setdefault("PYFLINK_CLIENT_EXECUTABLE", sys.executable)
    main()
