"""Kiểm tra bằng chứng bàn giao: mục nào đã có kết quả THẬT, mục nào còn thiếu. Không tự điền, không giả lập.

    python scripts/handover_check.py                 # in bảng và ghi docs/kiem_thu/BAN_GIAO_KIEM_TRA.md
    python scripts/handover_check.py --evidence data/evidence/<thời điểm>   # chỉ định gói bằng chứng của lần chạy Live

Thoát mã 1 nếu còn mục THIẾU hoặc KHÔNG ĐẠT. Các log do `scripts/run_and_log.py` tạo (mã thoát 0) mới được tính là đạt.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

OK, MISSING, FAIL = "ĐẠT", "THIẾU", "KHÔNG ĐẠT"
REQUIRED_SHOTS = ["redpanda_console_topics.png", "redpanda_console_groups.png", "flink_checkpoint.png", "sqlite_agg_prices.png",
                  "dashboard_iiia.png", "dashboard_iiib.png", "e2e_report.png"]
LOGS = [("setup_flink_check", "Flink nạp được connector JAR 5.1.0-2.3 (`setup_flink.py --check`)"),
        ("flink_checkpoint", "Checkpoint và khôi phục sau kill trên Flink của máy bạn (`verify_flink_checkpoint.py`)"),
        ("flink_sql", "Câu SQL gom cửa sổ khớp đáp án Python trên Flink của máy bạn (`verify_flink_sql.py`)"),
        ("drill_redpanda", "Diễn tập Redpanda + Flink: kill, khôi phục checkpoint, offset, không có message bất thường"),
        ("verify_redpanda", "Dữ liệu thật ở stock.raw và stock.agg.1m (`verify_redpanda_flow.py`)"),
        ("verify_finbert", "FinBERT thật chạy và ghi vào SQLite (`verify_finbert.py`)"),
        ("pytest", "Toàn bộ pytest trong môi trường sạch")]


def log_status(root: Path, name: str) -> tuple[str, str]:
    path = root / "docs" / "kiem_thu" / f"{name}_ket_qua.txt"
    if not path.is_file():
        return MISSING, f"chưa có {path.relative_to(root).as_posix()} (chạy qua scripts/run_and_log.py)"
    text = path.read_text(encoding="utf-8", errors="replace")
    code = next((int(m.group(1)) for line in reversed(text.splitlines()) if (m := re.match(r"Mã thoát:\s*(-?\d+)", line))), None)
    if code is None:
        return FAIL, "log không có dòng 'Mã thoát' (không do run_and_log.py tạo)"
    if code != 0:
        return FAIL, f"mã thoát {code}"
    if name == "pytest" and re.search(r"\b\d+ failed\b|\berror\b", text.split("Mã thoát")[0][-400:], re.I):
        return FAIL, "pytest báo lỗi"
    stamp = next((line.split(":", 1)[1].strip() for line in text.splitlines() if line.startswith("Thời điểm:")), "?")
    return OK, f"mã thoát 0, {stamp}"


def finbert_pinned(root: Path) -> tuple[str, str]:
    path = root / "requirements-finbert.txt"
    if not path.is_file():
        return MISSING, "không có requirements-finbert.txt"
    lines = [ln.split("#", 1)[0].strip() for ln in path.read_text(encoding="utf-8").splitlines()]
    pins = {m.group(1).lower(): m.group(2) for ln in lines if (m := re.match(r"([A-Za-z0-9_.\-]+)==(\S+)", ln))}
    absent = [n for n in ("torch", "transformers") if n not in pins]
    return (OK, f"torch=={pins['torch']}, transformers=={pins['transformers']}") if not absent else (MISSING, "chưa ghim: " + ", ".join(absent))


def gold_status(root: Path) -> tuple[str, str]:
    meta = root / "data" / "news" / "gold_labeled.meta.json"
    gold = root / "data" / "news" / "gold_labeled.csv"
    if not gold.is_file() or not meta.is_file():
        return MISSING, "chưa có data/news/gold_labeled.csv và gold_labeled.meta.json (gán nhãn rồi `gold_labeling merge`)"
    m = json.loads(meta.read_text(encoding="utf-8"))
    counts = m.get("label_counts", {})
    problems = []
    if m.get("n", 0) < 100:
        problems.append(f"chỉ {m.get('n', 0)} mẫu (< 100)")
    for lab in ("positive", "negative", "neutral"):
        if counts.get(lab, 0) < 10:
            problems.append(f"nhãn {lab} chỉ {counts.get(lab, 0)} mẫu (< 10)")
    kappa = m.get("cohen_kappa")
    if kappa is None or kappa != kappa:
        problems.append("chưa có hệ số kappa")
    return (FAIL, "; ".join(problems)) if problems else (OK, f"{m['n']} mẫu, kappa {kappa:.3f}, đồng thuận {m['initial_agreement'] * 100:.1f}%, loại {m['skipped_by_either']} mục skip")


def latest_bundle(root: Path, given: str | None) -> Path | None:
    if given:
        p = Path(given)
        return p if p.is_dir() else None
    base = root / "data" / "evidence"
    dirs = sorted(d for d in base.iterdir() if d.is_dir()) if base.is_dir() else []
    return dirs[-1] if dirs else None


def e2e_status(bundle: Path | None) -> list[tuple[str, str, str]]:
    if bundle is None:
        return [("Báo cáo E2E Live và gói bằng chứng cùng lần chạy", MISSING, "chưa có data/evidence/<thời điểm>/ (chạy `e2e_report --bundle`)")]
    report = bundle / "report" / "e2e_report.md"
    rows = []
    if not report.is_file():
        rows.append(("Báo cáo E2E trong gói bằng chứng", MISSING, str(report)))
    else:
        text = report.read_text(encoding="utf-8")
        table = [ln for ln in text.splitlines() if ln.startswith("| ") and ("ĐẠT" in ln or "CHƯA CÓ DỮ LIỆU" in ln)]
        bad = [ln.split("|")[1].strip() for ln in table if "KHÔNG ĐẠT" in ln or "CHƯA CÓ DỮ LIỆU" in ln]
        rows.append(("Mọi tiêu chí trong e2e_report đạt", OK if table and not bad else FAIL,
                     f"{len(table) - len(bad)}/{len(table)} tiêu chí đạt" + (f"; chưa đạt: {'; '.join(bad[:3])}" if bad else "")))
    manifest = bundle / "MANIFEST.json"
    rows.append(("Gói bằng chứng có MANIFEST (phiên bản, run_id, mã)", OK if manifest.is_file() else MISSING, manifest.name))
    shots = bundle / "screenshots"
    absent = [s for s in REQUIRED_SHOTS if not (shots / s).is_file()]
    rows.append(("Ảnh minh họa chụp từ chính lần chạy này", OK if not absent else MISSING,
                 "đủ " + str(len(REQUIRED_SHOTS)) + " ảnh" if not absent else "thiếu: " + ", ".join(absent)))
    return rows


def lock_status(root: Path) -> tuple[str, str]:
    """Lockfile đầy đủ (gồm phụ thuộc gián tiếp) và bản ghi runtime: Python, Java, PyFlink, JAR connector (+SHA-256), FinBERT (+revision)."""
    lock, env = root / "requirements.lock.txt", root / "environment_lock.json"
    if not lock.is_file() or not env.is_file():
        return MISSING, "chưa có requirements.lock.txt và environment_lock.json (chạy `python scripts/freeze_lock.py` sau khi hệ thống chạy thành công trên máy bạn)"
    head = (lock.read_text(encoding="utf-8").splitlines() or [""])[0]
    if "freeze_lock.py" not in head or "closure=full" not in head:
        return FAIL, "requirements.lock.txt không do freeze_lock.py (closure=full) sinh ra: có thể chỉ khóa gói trực tiếp"
    rec = json.loads(env.read_text(encoding="utf-8"))
    need = {"Python": rec.get("python"), "Java": rec.get("java"), "apache-flink": (rec.get("packages") or {}).get("apache-flink"),
            "JAR connector (phiên bản)": (rec.get("flink_connector") or {}).get("version"),
            "JAR connector (SHA-256)": (rec.get("flink_connector") or {}).get("sha256"),
            "FinBERT revision": (rec.get("finbert") or {}).get("revision"),
            "torch": (rec.get("finbert") or {}).get("torch"), "transformers": (rec.get("finbert") or {}).get("transformers")}
    gaps = [k for k, v in need.items() if not v]
    if gaps:
        return MISSING, "environment_lock.json còn thiếu: " + ", ".join(gaps) + " (chạy lại freeze_lock.py sau khi cài JAR và chạy FinBERT)"
    return OK, f"lock đầy đủ phụ thuộc; Python {need['Python']}, {need['Java']}, apache-flink {need['apache-flink']}, connector {need['JAR connector (phiên bản)']}"


def bundle_consistency(root: Path, bundle: Path | None) -> list[tuple[str, str, str]]:
    """Kho xác nhận Producer không lỗi trong lần chạy Live, và lockfile trong gói bằng chứng chính là lockfile hiện hành."""
    import hashlib
    if bundle is None:
        return []
    rows = []
    status = bundle / "status" / "producer_status.json"
    if status.is_file():
        ack = (json.loads(status.read_text(encoding="utf-8")).get("ack_store") or {})
        bad = ack.get("state") != "ok" or ack.get("flush_failures", 0) or ack.get("dropped", 0)
        rows.append(("Kho xác nhận Producer không lỗi trong lần chạy Live", FAIL if bad or not ack else OK,
                     f"state {ack.get('state')}, lỗi ghi {ack.get('flush_failures')}, bỏ {ack.get('dropped')}" if ack else "producer_status.json chưa có ack_store"))
    else:
        rows.append(("Kho xác nhận Producer không lỗi trong lần chạy Live", MISSING, "gói bằng chứng chưa có status/producer_status.json"))
    manifest = bundle / "MANIFEST.json"
    recorded = json.loads(manifest.read_text(encoding="utf-8")).get("lock_sha256", {}) if manifest.is_file() else {}
    now = {n: hashlib.sha256((root / n).read_bytes()).hexdigest() for n in ("requirements.lock.txt", "environment_lock.json") if (root / n).is_file()}
    if not recorded:
        rows.append(("Lockfile hiện hành trùng lockfile trong gói bằng chứng", MISSING, "gói bằng chứng tạo trước khi có lockfile: chạy freeze_lock.py rồi `e2e_report --bundle` lại"))
    else:
        diff = [n for n in recorded if recorded[n] != now.get(n)]
        rows.append(("Lockfile hiện hành trùng lockfile trong gói bằng chứng", FAIL if diff else OK,
                     ("khác: " + ", ".join(diff)) if diff else "trùng SHA-256 (cùng môi trường với lần chạy Live)"))
    return rows


def collect(root: Path = ROOT, evidence: str | None = None, check_drift: bool = False) -> list[tuple[str, str, str]]:
    rows = [(label, *log_status(root, name)) for name, label in LOGS]
    rows.append(("FinBERT: torch và transformers đã ghim", *finbert_pinned(root)))
    rows.append(("Tập nhãn tay `gold_labeled.csv` (≥ 100 mẫu, mỗi nhãn ≥ 10, có kappa)", *gold_status(root)))
    rows.extend(e2e_status(latest_bundle(root, evidence)))
    rows.append(("Lockfile đầy đủ + bản ghi runtime (Python, Java, PyFlink, JAR, FinBERT) từ môi trường đã chạy", *lock_status(root)))
    if check_drift:
        import importlib.util
        spec = importlib.util.spec_from_file_location("freeze_lock", root / "scripts" / "freeze_lock.py")
        fl = importlib.util.module_from_spec(spec); spec.loader.exec_module(fl)
        drift = fl.check(root)
        rows.append(("Môi trường hiện tại khớp lockfile (`freeze_lock.py --check`)", FAIL if drift else OK, "; ".join(drift[:3]) if drift else "không lệch"))
    rows.extend(bundle_consistency(root, latest_bundle(root, evidence)))
    return rows


def render(rows: list[tuple[str, str, str]]) -> str:
    lines = ["# Kiểm tra bằng chứng bàn giao", "", "| Hạng mục | Kết quả | Chi tiết |", "|---|---|---|"]
    lines += [f"| {a} | {b} | {c} |" for a, b, c in rows]
    ok = sum(1 for _, b, _ in rows if b == OK)
    lines += ["", f"**{ok}/{len(rows)} hạng mục đạt.** Mục THIẾU/KHÔNG ĐẠT phải có kết quả thật trước khi nộp; không điền tay."]
    return "\n".join(lines) + "\n"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--evidence", help="Thư mục gói bằng chứng của lần chạy Live")
    args = ap.parse_args()
    rows = collect(ROOT, args.evidence, check_drift=True)
    text = render(rows)
    print(text)
    out = ROOT / "docs" / "kiem_thu" / "BAN_GIAO_KIEM_TRA.md"
    out.write_text(text, encoding="utf-8")
    return 0 if all(b == OK for _, b, _ in rows) else 1


if __name__ == "__main__":
    raise SystemExit(main())
