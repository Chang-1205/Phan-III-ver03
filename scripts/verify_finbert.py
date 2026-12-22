"""Chạy FinBERT THẬT trên vài tiêu đề và xác nhận kết quả được ghi vào SQLite.

    python scripts/verify_finbert.py              # ghi vào SQLite tạm, đọc lại và kiểm tra
    python scripts/verify_finbert.py --real-db    # ghi vào data/news/news_sentiment.db (CSDL thật của dự án)
    python scripts/verify_finbert.py --pin        # nếu đạt, ghim phiên bản torch/transformers vào requirements-finbert.txt

Lần đầu tải mô hình ProsusAI/finbert (~440 MB) từ Hugging Face nên cần Internet. Kiểm tra: mô hình nạp được; tin tiếng Anh
được chấm (xác suất cộng ≈ 1); tin tiếng Việt KHÔNG bị FinBERT chấm; dòng ghi vào SQLite có model='finbert'.
"""
from __future__ import annotations

import argparse
import sqlite3
import sys
import tempfile
from importlib.metadata import version
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

SAMPLES = [
    ("Apple beats earnings estimates as iPhone sales surge", "AAPL"),
    ("Tesla shares plunge after recall and weak delivery numbers", "TSLA"),
    ("Microsoft announces new office in Dublin", "MSFT"),
    ("Cổ phiếu Nvidia tăng mạnh sau báo cáo lợi nhuận quý", "NVDA"),      # tiếng Việt: FinBERT phải bỏ qua
]


def build_articles() -> list[dict]:
    return [{"id": f"verify:{i}", "provider": "verify", "source": "verify_finbert", "published_at": "2026-12-15T16:10:00Z",
             "headline": h, "summary": "", "url": "", "symbols": [sym], "author": ""} for i, (h, sym) in enumerate(SAMPLES)]


def run_check(analyzer, db_path: Path | None) -> list[tuple[bool, str]]:
    """Chạy toàn bộ kiểm tra với bộ phân tích cho trước (tách ra để test được bằng bộ giả)."""
    from modules.sentiment import config as cfg
    from modules.sentiment import storage
    from modules.sentiment.pipeline import process_articles

    old_symbols = cfg.SYMBOLS
    cfg.SYMBOLS = sorted(set(cfg.SYMBOLS) | {s for _, s in SAMPLES})
    try:
        stats: dict = {}
        scored = process_articles(build_articles(), analyzer, db_path=db_path, export=False, stats=stats)
    finally:
        cfg.SYMBOLS = old_symbols
    checks: list[tuple[bool, str]] = []
    english = [r for r in scored if r["news_id"] != "verify:3"]
    checks.append((len(english) == 3, f"3 tiêu đề tiếng Anh được chấm (thực tế {len(english)})"))
    checks.append((all(abs(r["p_neg"] + r["p_neu"] + r["p_pos"] - 1) < 0.01 for r in scored), "Xác suất p_neg + p_neu + p_pos ≈ 1"))
    checks.append((stats.get("skipped_language", 0) == 1 and all(r["news_id"] != "verify:3" for r in scored),
                   "Tiêu đề tiếng Việt bị bỏ qua (không đưa vào FinBERT)"))
    with sqlite3.connect(db_path or cfg.NEWS_DB) as con:
        rows = con.execute("SELECT news_id, label, model FROM news_scored WHERE news_id LIKE 'verify:%' AND model = ?",
                           (analyzer.name,)).fetchall()
    checks.append((len(rows) == len(scored) and len(rows) > 0, f"SQLite có {len(rows)} dòng model='{analyzer.name}' vừa ghi"))
    for r in scored:
        print(f"   {r['label']:<8} score={r['score']:+.3f}  {r['headline'][:70]}")
    return checks


def pin_requirements(path: Path = ROOT / "requirements-finbert.txt") -> str:
    torch_v, tf_v = version("torch"), version("transformers")
    text = path.read_text(encoding="utf-8")
    lines = [ln for ln in text.splitlines() if ln.strip() and not ln.startswith(("transformers", "torch"))
             and "CHƯA ghim" not in ln and "ghim bằng" not in ln]
    lines += [f"# Đã ghim sau khi `scripts/verify_finbert.py` đạt (Python {sys.version.split()[0]}).",
              f"transformers=={tf_v}", f"torch=={torch_v}"]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return f"transformers=={tf_v}, torch=={torch_v}"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--real-db", action="store_true", help="Ghi vào CSDL thật của dự án thay vì SQLite tạm")
    ap.add_argument("--pin", action="store_true", help="Nếu đạt, ghim torch/transformers vào requirements-finbert.txt")
    args = ap.parse_args()
    try:
        from modules.sentiment.sentiment import FinBertAnalyzer
        analyzer = FinBertAnalyzer()
    except Exception as exc:  # noqa: BLE001
        print(f"LỖI: không nạp được FinBERT ({type(exc).__name__}: {exc}).\n"
              "Cần: pip install -r requirements-finbert.txt và Internet để tải ProsusAI/finbert lần đầu.")
        return 1
    with tempfile.TemporaryDirectory() as tmp:
        db = None if args.real_db else Path(tmp) / "verify.db"
        checks = run_check(analyzer, db)
    for ok, text in checks:
        print(("ĐẠT " if ok else "LỖI ") + text)
    if all(ok for ok, _ in checks):
        print("ĐẠT: FinBERT chạy thật và ghi được vào SQLite.")
        if args.pin:
            print("Đã ghim: " + pin_requirements())
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
