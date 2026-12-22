"""Chạy một lệnh và LƯU kết quả thật làm bằng chứng bàn giao vào docs/kiem_thu/<tên>_ket_qua.txt.

    python scripts/run_and_log.py setup_flink_check  -- python scripts/setup_flink.py --check
    python scripts/run_and_log.py drill_redpanda     -- python scripts/drill_redpanda_flink.py
    python scripts/run_and_log.py verify_redpanda    -- python scripts/verify_redpanda_flow.py --wait 300
    python scripts/run_and_log.py verify_finbert     -- python scripts/verify_finbert.py --pin
    python scripts/run_and_log.py pytest             -- python -m pytest -v -rs

File ghi: thời điểm, môi trường (Python, Java, phiên bản các gói chính), lệnh, toàn bộ đầu ra và dòng "Mã thoát: N".
`scripts/handover_check.py` chỉ chấp nhận kết quả khi có file này với mã thoát 0.
"""
from __future__ import annotations

import subprocess
import sys
from datetime import datetime, timezone
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = ROOT / "docs" / "kiem_thu"
KEY_PACKAGES = ("apache-flink", "confluent-kafka", "alpaca-py", "pandas", "numpy", "streamlit", "plotly", "torch", "transformers", "pytest")


def environment_lines() -> list[str]:
    java = "không thấy"
    try:
        java = (subprocess.run(["java", "-version"], capture_output=True, text=True, timeout=15).stderr or "").splitlines()[0]
    except (OSError, IndexError, subprocess.TimeoutExpired):
        pass
    pk = []
    for name in KEY_PACKAGES:
        try:
            pk.append(f"{name}=={version(name)}")
        except PackageNotFoundError:
            pass
    return [f"Python: {sys.version.split()[0]}", f"Java: {java}", "Gói: " + ", ".join(pk)]


def exit_code_of(text: str) -> int | None:
    for line in reversed(text.splitlines()):
        if line.startswith("Mã thoát:"):
            try:
                return int(line.split(":", 1)[1])
            except ValueError:
                return None
    return None


def run(name: str, command: list[str], out_dir: Path = OUT_DIR, cwd: Path = ROOT) -> int:
    out_dir.mkdir(parents=True, exist_ok=True)
    started = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    proc = subprocess.run(command, cwd=cwd, capture_output=True, text=True, encoding="utf-8", errors="replace")
    body = (proc.stdout or "") + (("\n[stderr]\n" + proc.stderr) if proc.stderr.strip() else "")
    header = [f"# {name}", f"Thời điểm: {started}", *environment_lines(), "Lệnh: " + " ".join(command), ""]
    path = out_dir / f"{name}_ket_qua.txt"
    path.write_text("\n".join(header) + body.rstrip() + f"\n\nMã thoát: {proc.returncode}\n", encoding="utf-8")
    print(body.rstrip())
    print(f"\nĐã lưu {path} (mã thoát {proc.returncode})")
    return proc.returncode


def main() -> int:
    if len(sys.argv) < 4 or sys.argv[2] != "--":
        print(__doc__)
        return 2
    name = sys.argv[1]
    if not name.replace("_", "").isalnum():
        print("Tên chỉ gồm chữ, số, dấu gạch dưới")
        return 2
    return run(name, sys.argv[3:])


if __name__ == "__main__":
    raise SystemExit(main())
