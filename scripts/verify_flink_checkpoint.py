"""Kiểm chứng checkpoint/khôi phục của Flink KHÔNG cần Redpanda hay JAR (datagen -> COUNT(*) -> print).

    python scripts/verify_flink_checkpoint.py

Dùng đúng `configure_checkpointing` và `latest_checkpoint` của modules/data_pipeline/flink_job.py:
  1) chạy job, chờ có checkpoint, giết tiến trình đột ngột (không đóng sạch);
  2) chạy lại và khôi phục từ checkpoint mới nhất;
  3) ĐẠT nếu bộ đếm tiếp tục từ giá trị đã checkpoint (không quay về 1).
Cần PyFlink và Java. Bài kiểm tra này chứng minh cơ chế checkpoint trên máy bạn; còn việc phục hồi offset Kafka
chỉ kiểm chứng được khi chạy job thật với Redpanda (xem README).
"""
from __future__ import annotations

import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CHILD = r'''
import os, sys, time
sys.path.insert(0, os.environ["PROJECT_ROOT"])
from pyflink.table import EnvironmentSettings, TableEnvironment
from modules.data_pipeline import config as cfg
from modules.data_pipeline.flink_job import configure_checkpointing, latest_checkpoint
restore = latest_checkpoint(cfg.FLINK_CHECKPOINT_DIR) if os.environ.get("RESTORE") == "1" else None
print("RESTORE_FROM", restore, flush=True)
t = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
conf = t.get_config()
conf.set("parallelism.default", "2")
configure_checkpointing(conf, restore)
t.execute_sql("CREATE TABLE src (id BIGINT) WITH ('connector'='datagen','rows-per-second'='5')")
t.execute_sql("CREATE TABLE snk (c BIGINT) WITH ('connector'='print')")
t.execute_sql("INSERT INTO snk SELECT COUNT(*) FROM src")
time.sleep(3600)
'''


def run_child(env: dict, seconds: float) -> str:
    proc = subprocess.Popen([sys.executable, "-c", CHILD], env=env, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True)
    time.sleep(seconds)
    proc.kill()                                   # giết đột ngột, không cho Flink đóng sạch
    out, _ = proc.communicate(timeout=30)
    return out


def counts(output: str) -> list[int]:
    return [int(m) for m in re.findall(r"^\+U\[(\d+)\]", output, flags=re.M)]


def main() -> int:
    with tempfile.TemporaryDirectory() as tmp:
        env = {**os.environ, "PROJECT_ROOT": str(ROOT), "FLINK_CHECKPOINT_DIR": str(Path(tmp) / "ckpt"),
               "FLINK_CHECKPOINT_INTERVAL_MS": "2000", "PYFLINK_CLIENT_EXECUTABLE": sys.executable}
        print("Lần 1: chạy mới ~35 giây rồi kill...")
        first = counts(run_child({**env, "RESTORE": "0"}, 35))
        ckpts = sorted(Path(tmp, "ckpt").glob("*/chk-*/_metadata"))
        if not first or not ckpts:
            print(f"LỖI: không có kết quả/checkpoint (đếm={len(first)}, checkpoint={len(ckpts)}). Kiểm tra Java và PyFlink.")
            return 1
        print(f"  bộ đếm cuối lần 1 = {first[-1]}, số checkpoint còn giữ = {len(ckpts)}")
        print("Lần 2: khôi phục từ checkpoint mới nhất...")
        second = counts(run_child({**env, "RESTORE": "1"}, 25))
        if not second:
            print("LỖI: lần 2 không sinh kết quả.")
            return 1
        print(f"  bộ đếm đầu lần 2 = {second[0]}, cuối = {second[-1]}")
        # đầu lần 2 phải nằm quanh giá trị đã checkpoint (<= cuối lần 1 + vài bản ghi), không quay về ~1
        if second[0] > first[-1] * 0.5 and second[0] <= first[-1] + 100:
            print("ĐẠT: job khôi phục trạng thái từ checkpoint sau khi bị kill.")
            return 0
        print("LỖI: bộ đếm không tiếp tục từ checkpoint.")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
