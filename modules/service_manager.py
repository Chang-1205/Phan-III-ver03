"""Khởi động/dừng các dịch vụ của pipeline ngay từ Streamlit (mỗi dịch vụ là một tiến trình nền, log riêng)."""
import json, os, socket, subprocess, sys, time
from pathlib import Path

import psutil
from dotenv import dotenv_values

from modules.data_pipeline import config as acfg
from modules.sentiment import config as ncfg
from modules.symbols import configured_symbols

ROOT = Path(__file__).resolve().parents[1]
LOG_DIR = ROOT / "data" / "launcher_logs"
PID_FILE = LOG_DIR / "services.json"
# tên: (nhãn, tham số `python -m`, file trạng thái, số giây còn được coi là đang chạy)
SERVICES = {
    "flink": ("Flink (cửa sổ 1 phút)", ["modules.data_pipeline.flink_job"], acfg.FLINK_STATUS, 15),
    "consumer": ("Consumer (lưu giá)", ["modules.data_pipeline.consumer"], acfg.CONSUMER_STATUS, 15),
    "finbert": ("FinBERT (phân tích cảm xúc)", ["modules.sentiment.sentiment_worker", "--model", "finbert", "--from-beginning"], ncfg.FINBERT_STATUS, 120),
    "news": ("Thu thập tin tức", ["modules.sentiment.news_collector", "--lookback-hours", "24"], ncfg.COLLECTOR_STATUS, 180),
    "producer": ("Producer (thu thập giá)", ["modules.data_pipeline.producer"], acfg.PRODUCER_STATUS, 15),
}


def env() -> dict:
    """Đọc lại .env mỗi lần để khóa Alpaca vừa điền có hiệu lực, không cần mở lại Streamlit."""
    values = {k: v for k, v in dotenv_values(ROOT / ".env").items() if v is not None}
    return {**os.environ, **values, "PYTHONIOENCODING": "utf-8", "PYTHONUNBUFFERED": "1"}


def has_keys() -> bool:
    e = env()
    return bool(e.get("ALPACA_API_KEY", "").strip() and e.get("ALPACA_API_SECRET", "").strip())


def broker_up() -> bool:
    host, _, port = acfg.KAFKA_BOOTSTRAP.rpartition(":")
    try:
        with socket.create_connection((host or "localhost", int(port)), timeout=0.5):
            return True
    except OSError:
        return False


def _pids() -> dict:
    try:
        return json.loads(PID_FILE.read_text())
    except (OSError, ValueError):
        return {}


def _process(name: str):
    info = _pids().get(name)
    try:
        p = psutil.Process(info["pid"])
        # so thời điểm tạo để không nhầm khi hệ điều hành tái sử dụng PID
        return p if abs(p.create_time() - info["created"]) < 1 and p.status() != psutil.STATUS_ZOMBIE else None
    except (TypeError, KeyError, psutil.Error):
        return None


def state(name: str) -> str:
    """'running' | 'starting' | 'stopped' (tính cả dịch vụ được chạy tay trong terminal)."""
    _, _, status_file, max_age = SERVICES[name]
    s = acfg.read_status(status_file)
    fresh = s.get("running") and acfg.utc_now_ms() - s.get("updated_ms", 0) < max_age * 1000
    proc = _process(name)
    if fresh:
        return "running"
    return "starting" if proc else "stopped"


def log_tail(name: str, lines: int = 25) -> str:
    try:
        return "\n".join((LOG_DIR / f"{name}.log").read_text(encoding="utf-8", errors="replace").splitlines()[-lines:])
    except OSError:
        return ""


def run(args: list[str], timeout: int = 900) -> None:
    r = subprocess.run(args, cwd=ROOT, env=env(), capture_output=True, text=True, errors="replace", timeout=timeout)
    if r.returncode:
        raise RuntimeError((r.stderr or r.stdout)[-1500:])


def start(names=tuple(SERVICES)) -> None:
    if not has_keys():
        raise RuntimeError("Chưa điền ALPACA_API_KEY và ALPACA_API_SECRET trong file .env.")
    if not configured_symbols():
        raise RuntimeError("Hãy nhập mã cổ phiếu và bấm Lưu cài đặt trước.")
    if not broker_up():
        run(["docker", "compose", "up", "-d"])
        for _ in range(60):
            if broker_up():
                break
            time.sleep(1)
        time.sleep(5)
    if not Path(acfg.FLINK_KAFKA_JAR).exists() and not (ROOT / acfg.FLINK_KAFKA_JAR).exists():
        run([sys.executable, "scripts/setup_flink.py"])
    for module in ("modules.data_pipeline.create_topics", "modules.sentiment.create_topics"):
        run([sys.executable, "-m", module], 90)
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    pids = _pids()
    flags = {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.CREATE_NO_WINDOW} \
        if os.name == "nt" else {"start_new_session": True}
    for name in names:
        if state(name) != "stopped":
            continue
        with open(LOG_DIR / f"{name}.log", "w", encoding="utf-8") as log:
            p = subprocess.Popen([sys.executable, "-m", *SERVICES[name][1]], cwd=ROOT, env=env(),
                                 stdout=log, stderr=subprocess.STDOUT, **flags)
        pids[name] = {"pid": p.pid, "created": psutil.Process(p.pid).create_time()}
        PID_FILE.write_text(json.dumps(pids))


def stop(names=tuple(SERVICES)) -> None:
    """Chỉ dừng tiến trình do giao diện khởi động; Redpanda được giữ lại để không mất dữ liệu."""
    for name in names:
        proc = _process(name)
        if not proc:
            continue
        family = proc.children(recursive=True) + [proc]
        for p in family:
            try:
                p.terminate()
            except psutil.Error:
                pass
        for p in psutil.wait_procs(family, timeout=8)[1]:
            p.kill()
        status_file = SERVICES[name][2]
        ncfg.write_status(status_file, {**acfg.read_status(status_file), "running": False})
