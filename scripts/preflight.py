"""Kiểm tra môi trường trước khi chạy dự án (dành cho người chưa từng chạy).

    python scripts/preflight.py

In từng mục ĐẠT / CẢNH BÁO / LỖI kèm cách sửa. Không in khóa API. Thoát mã 1 nếu có LỖI.
"""
from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
OK, WARN, FAIL = "ĐẠT   ", "CẢNH BÁO", "LỖI   "


def check_python() -> tuple[str, str, str]:
    v = sys.version_info
    ok = (3, 9) <= (v.major, v.minor) <= (3, 12)
    return (OK if ok else FAIL, f"Python {v.major}.{v.minor}.{v.micro}",
            "" if ok else "Cần Python 3.9–3.12 (PyFlink chưa hỗ trợ 3.13)")


def java_major() -> int | None:
    exe = shutil.which("java")
    if not exe:
        return None
    try:
        out = subprocess.run([exe, "-version"], capture_output=True, text=True, timeout=15)
    except (OSError, subprocess.TimeoutExpired):
        return None
    text = (out.stderr or out.stdout).split("\n", 1)[0]
    import re
    m = re.search(r'"(\d+)(?:\.(\d+))?', text)
    if not m:
        return None
    major = int(m.group(1))
    return int(m.group(2)) if major == 1 and m.group(2) else major


def check_java() -> tuple[str, str, str]:
    major = java_major()
    if major is None:
        return FAIL, "Không thấy Java", "Cài JDK 17 hoặc 21 và thêm vào PATH (PyFlink cần Java)"
    if major in (17, 21):
        return OK, f"Java {major}", ""
    return WARN, f"Java {major}", "Khuyến nghị Java 17 hoặc 21 cho PyFlink 2.x"


def check_packages() -> list[tuple[str, str, str]]:
    rows = []
    for pkg, need in (("pandas", None), ("numpy", None), ("streamlit", None), ("plotly", None), ("confluent-kafka", None),
                      ("alpaca-py", None), ("python-dotenv", None), ("requests", None), ("psutil", None), ("pytest", None),
                      ("apache-flink", "2.3.")):
        try:
            ver = version(pkg)
        except PackageNotFoundError:
            rows.append((FAIL, f"{pkg} chưa cài", "pip install -r requirements.txt"))
            continue
        if need and not ver.startswith(need):
            rows.append((FAIL, f"{pkg} {ver}", f"Connector Kafka 5.1.0-2.3 cần Flink {need}x"))
        else:
            rows.append((OK, f"{pkg} {ver}", ""))
    return rows


def check_jar() -> tuple[str, str, str]:
    jar = ROOT / "jars" / "flink-sql-connector-kafka.jar"
    ver = ROOT / "jars" / "flink-sql-connector-kafka.version"
    if not jar.is_file():
        return FAIL, "Chưa có jars/flink-sql-connector-kafka.jar", "python scripts/setup_flink.py"
    recorded = ver.read_text(encoding="utf-8").strip() if ver.is_file() else "không rõ phiên bản"
    if recorded == "5.1.0-2.3":
        return OK, f"JAR connector {recorded}", "chạy thêm: python scripts/setup_flink.py --check"
    return WARN, f"JAR connector {recorded}", "Khác bản cố định 5.1.0-2.3; chạy `python scripts/setup_flink.py --check` để biết có nạp được không"


def check_env() -> list[tuple[str, str, str]]:
    rows = []
    env = ROOT / ".env"
    if not env.is_file():
        return [(FAIL, "Chưa có file .env", "Sao chép .env.example thành .env rồi điền ALPACA_API_KEY, ALPACA_API_SECRET")]
    try:
        from dotenv import dotenv_values
        values = dotenv_values(env)
    except ImportError:
        values = {}
    for key in ("ALPACA_API_KEY", "ALPACA_API_SECRET"):
        filled = bool((values.get(key) or "").strip())
        rows.append((OK if filled else FAIL, f"{key} {'đã điền' if filled else 'còn trống'}", "" if filled else "Điền khóa Alpaca trong .env"))
    try:
        from modules.symbols import assert_experiment_symbols, configured_symbols
        syms = assert_experiment_symbols()
        rows.append((OK, f"SYMBOLS = {', '.join(syms)} (đủ 5 mã)", ""))
        from modules.sentiment import config as ncfg
        miss = ncfg.missing_aliases(configured_symbols())
        rows.append((OK, "Mọi mã đều có alias công ty", "") if not miss else
                    (WARN, "Thiếu alias: " + ", ".join(miss), "Thêm vào aliases.json"))
    except ValueError as exc:
        rows.append((FAIL, "SYMBOLS không hợp lệ", str(exc)))
    return rows


def check_broker() -> list[tuple[str, str, str]]:
    from modules.data_pipeline import config as cfg
    host, _, port = cfg.KAFKA_BOOTSTRAP.rpartition(":")
    rows = []
    docker = shutil.which("docker")
    rows.append((OK if docker else WARN, "Docker " + ("có" if docker else "không thấy"), "" if docker else "Cần Docker Desktop để chạy Redpanda"))
    try:
        with socket.create_connection((host or "localhost", int(port)), timeout=2):
            rows.append((OK, f"Redpanda trả lời tại {cfg.KAFKA_BOOTSTRAP}", ""))
    except OSError:
        rows.append((WARN, f"Chưa kết nối được Redpanda tại {cfg.KAFKA_BOOTSTRAP}", "docker compose up -d rồi python -m modules.data_pipeline.create_topics"))
        return rows
    try:
        from confluent_kafka.admin import AdminClient
        topics = set(AdminClient({"bootstrap.servers": cfg.KAFKA_BOOTSTRAP}).list_topics(timeout=8).topics)
        for t in (cfg.TOPIC_RAW, cfg.TOPIC_AGG, "news.raw", "news.scored"):
            rows.append((OK if t in topics else WARN, f"Topic {t} {'có' if t in topics else 'chưa có'}",
                         "" if t in topics else "Chạy create_topics của III.A và III.B"))
    except Exception as exc:  # noqa: BLE001
        rows.append((WARN, f"Không liệt kê được topic: {exc}", ""))
    return rows


def check_pip_consistency() -> tuple[str, str, str]:
    """`pip check`: phát hiện gói cài sai/thiếu phụ thuộc. Cảnh báo (không lỗi) vì có thể do gói ngoài dự án trên máy bạn."""
    try:
        out = subprocess.run([sys.executable, "-m", "pip", "check"], capture_output=True, text=True, timeout=120)
    except (OSError, subprocess.TimeoutExpired) as exc:
        return WARN, f"Không chạy được pip check ({exc})", ""
    if out.returncode == 0:
        return OK, "pip check: không có xung đột phụ thuộc", ""
    first = (out.stdout or out.stderr).strip().splitlines()[:2]
    return WARN, "pip check báo xung đột: " + " | ".join(first), "Xem `pip check`; chỉ cần sửa nếu gói liên quan tới dự án (requirements.txt)"


def check_finbert() -> tuple[str, str, str]:
    try:
        torch_v, tf_v = version("torch"), version("transformers")
    except PackageNotFoundError:
        return WARN, "torch/transformers chưa cài (tuỳ chọn)", "Không cài thì III.B tự dùng bộ từ điển; muốn FinBERT: pip install -r requirements-finbert.txt"
    return OK, f"torch {torch_v}, transformers {tf_v}", "chạy thêm: python scripts/verify_finbert.py"


def main() -> int:
    rows: list[tuple[str, str, str]] = [check_python(), check_java(), *check_packages(), check_jar(), *check_env(),
                                        *check_broker(), check_pip_consistency(), check_finbert()]
    for status, text, hint in rows:
        print(f"{status} {text}" + (f"  ->  {hint}" if hint else ""))
    fails = sum(1 for r in rows if r[0] == FAIL)
    print(f"\n{fails} lỗi, {sum(1 for r in rows if r[0] == WARN)} cảnh báo.")
    return 1 if fails else 0


if __name__ == "__main__":
    raise SystemExit(main())
