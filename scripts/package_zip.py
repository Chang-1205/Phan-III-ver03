"""Đóng gói bản bàn giao ZIP sạch (UTF-8), loại mọi dữ liệu chạy/kiểm thử và bí mật.

    python scripts/package_zip.py                          # -> dist/Phan-III-hoan-chinh.zip
    python scripts/package_zip.py --out ten_khac.zip
    python scripts/package_zip.py --verify some.zip        # chỉ kiểm tra một ZIP có sẵn

Luôn loại: .env (khóa Alpaca), .git, __pycache__, venv, file trạng thái (*_status.json), SQLite (*.db, *.db-wal, *.db-shm)
ngoài data/archive, checkpoint Flink, gói bằng chứng, báo cáo e2e, nhật ký chạy (invalid_records, dead_letter, source_log),
JAR connector và mọi file sinh ra trong data/stock, data/news (trừ .gitkeep và gold_mini.csv). `--verify` thoát mã 1 nếu
ZIP còn chứa thứ bị loại hoặc tên file không phải UTF-8.
"""
from __future__ import annotations

import argparse
import fnmatch
import sys
import zipfile
from pathlib import Path, PurePosixPath

ROOT = Path(__file__).resolve().parents[1]
KEEP_IN_WORKDIRS = {"data/stock/.gitkeep", "data/news/gold_mini.csv"}
ALWAYS_DIRS = {".git", "__pycache__", ".pytest_cache", ".venv", "venv", "dist", "flink_checkpoints", "evidence", ".mypy_cache"}
GLOBS = ("*.pyc", "*.pyo", "*.db-wal", "*.db-shm", "*_status.json", "e2e_report.md", "invalid_records.jsonl",
         "dead_letter.jsonl", "source_log.jsonl", "late_data_report.json", "raw_trades_legacy_*.csv")


def is_excluded(rel: str) -> bool:
    """rel: đường dẫn tương đối kiểu POSIX. True nếu file KHÔNG được đưa vào bản bàn giao."""
    p = PurePosixPath(rel)
    parts = p.parts
    if rel == ".env" or (p.name.startswith(".env") and p.name != ".env.example"):
        return True
    if any(part in ALWAYS_DIRS for part in parts):
        return True
    if parts[:2] == ("data", "archive"):                     # kho lưu trữ có chủ đích, kèm data/README.md
        return False
    if any(fnmatch.fnmatch(p.name, g) for g in GLOBS):
        return True
    if parts[0] == "jars" and p.name != ".gitkeep":
        return True
    if p.name.endswith(".db"):
        return True
    if parts[0] == "data" and len(parts) >= 3 and parts[1] in {"stock", "news"} and rel not in KEEP_IN_WORKDIRS:
        return True                                          # mọi thứ sinh ra trong thư mục làm việc
    if rel == "data/processed_prices.csv":
        return True
    return False


def collect(root: Path = ROOT) -> list[Path]:
    return sorted(p for p in root.rglob("*") if p.is_file() and not is_excluded(p.relative_to(root).as_posix()))


def build(out: Path, root: Path = ROOT, top: str = "Phan-III") -> int:
    out.parent.mkdir(parents=True, exist_ok=True)
    if out.exists():
        out.unlink()
    files = collect(root)
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:    # zipfile tự đặt cờ UTF-8 cho tên không phải ASCII
        for f in files:
            z.write(f, f"{top}/{f.relative_to(root).as_posix()}")
    return len(files)


def verify(zip_path: Path) -> list[str]:
    problems = []
    with zipfile.ZipFile(zip_path) as z:
        for info in z.infolist():
            rel = info.filename.split("/", 1)[1] if "/" in info.filename else info.filename
            if is_excluded(rel):
                problems.append(f"không được có trong ZIP: {info.filename}")
            if not info.filename.isascii() and not info.flag_bits & 0x800:
                problems.append(f"tên file thiếu cờ UTF-8: {info.filename}")
    return problems


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default=str(ROOT / "dist" / "Phan-III-hoan-chinh.zip"))
    ap.add_argument("--verify", metavar="ZIP", help="Chỉ kiểm tra ZIP có sẵn")
    args = ap.parse_args()
    if args.verify:
        problems = verify(Path(args.verify))
    else:
        out = Path(args.out)
        print(f"Đã đóng gói {build(out)} file vào {out}")
        problems = verify(out)
    for p in problems:
        print("LỖI " + p)
    print("ĐẠT: ZIP sạch." if not problems else f"{len(problems)} vấn đề.")
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main())
