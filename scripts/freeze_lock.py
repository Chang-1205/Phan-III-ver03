"""Khóa môi trường ĐÃ CHẠY thành công: lockfile đầy đủ phụ thuộc Python + bản ghi runtime (Python, Java, PyFlink, JAR, Docker, FinBERT).

    python scripts/freeze_lock.py            # ghi requirements.lock.txt và environment_lock.json
    python scripts/freeze_lock.py --check    # so môi trường hiện tại với hai file đó

Phạm vi KHÓA (tái lập được): mọi gói Python mà các gói trong requirements*.txt cần, kể cả phụ thuộc gián tiếp, đúng phiên bản đang cài.
Phạm vi chỉ GHI NHẬN (không đảm bảo tái lập bit-for-bit): phiên bản Python và Java, hệ điều hành, JAR connector (ghi SHA-256),
Docker image (ghi tag, không có digest), trọng số FinBERT (ghi revision nếu đã tải về). Vì vậy KHÔNG được mô tả kết quả là "tái lập hoàn
toàn môi trường"; chỉ là "khóa phụ thuộc Python đầy đủ và ghi nhận runtime". Chạy lệnh này SAU KHI hệ thống đã chạy thành công trên máy bạn.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import platform
import re
import subprocess
import sys
from datetime import datetime, timezone
from importlib.metadata import PackageNotFoundError, distribution
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REQ_FILES = ("requirements.txt", "requirements-finbert.txt")
LOCK_MARKER = "closure=full"
SCOPE_NOTE = ("Khóa: mọi gói Python (trực tiếp và gián tiếp) của môi trường đã chạy. Chỉ ghi nhận, không đảm bảo tái lập bit-for-bit: "
              "Python, Java, hệ điều hành, JAR connector (SHA-256), Docker image (tag), trọng số FinBERT (revision).")


def canon(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def _requirement_cls():
    try:
        from packaging.requirements import Requirement
    except ImportError:                      # pip luôn kèm bản đóng gói của packaging
        from pip._vendor.packaging.requirements import Requirement
    return Requirement


def direct_packages(root: Path = ROOT) -> list[str]:
    names: list[str] = []
    for fname in REQ_FILES:
        path = root / fname
        if not path.is_file():
            continue
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.split("#", 1)[0].strip()
            if not line or line.startswith("-"):
                continue
            m = re.match(r"([A-Za-z0-9_.\-]+)", line)
            if m and canon(m.group(1)) not in {canon(n) for n in names}:
                names.append(m.group(1))
    return names


def closure(direct: list[str], get_dist=distribution) -> tuple[dict[str, str], list[str], list[str]]:
    """Bao đóng phụ thuộc: (tên chuẩn hoá -> phiên bản, gói trực tiếp chưa cài, phụ thuộc gián tiếp cần mà chưa cài).

    Điều kiện môi trường (marker) được đánh giá trên máy hiện tại; yêu cầu thuộc extra không được kéo vào.
    """
    Requirement = _requirement_cls()
    versions: dict[str, str] = {}
    missing_direct: list[str] = []
    missing_indirect: list[str] = []
    seen: set[str] = set()
    queue = [(n, True) for n in direct]
    while queue:
        name, is_direct = queue.pop(0)
        key = canon(name)
        if key in seen:
            continue
        seen.add(key)
        try:
            dist = get_dist(name)
        except PackageNotFoundError:
            (missing_direct if is_direct else missing_indirect).append(name)
            continue
        versions[key] = dist.version
        for raw in dist.requires or []:
            try:
                req = Requirement(raw)
            except Exception:                # noqa: BLE001 - yêu cầu không phân tích được: bỏ qua, không làm hỏng lock
                continue
            if req.marker is not None and not req.marker.evaluate({"extra": ""}):
                continue
            queue.append((req.name, False))
    return versions, missing_direct, missing_indirect


def render_lock(versions: dict[str, str], missing_direct: list[str], missing_indirect: list[str], direct: list[str]) -> str:
    when = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    lines = [f"# Lock {LOCK_MARKER}: toàn bộ phụ thuộc Python (trực tiếp + gián tiếp), sinh bởi scripts/freeze_lock.py lúc {when}, Python {sys.version.split()[0]}.",
             f"# {SCOPE_NOTE}", "# Runtime xem environment_lock.json. Cài thường ngày vẫn dùng requirements.txt; file này để tái lập phụ thuộc Python."]
    direct_keys = {canon(n) for n in direct}
    lines += [f"{k}=={v}" + ("" if k in direct_keys else "  # gián tiếp") for k, v in sorted(versions.items())]
    lines += [f"# chưa cài (gói trực tiếp, không ghim): {n}" for n in missing_direct]
    lines += [f"# phụ thuộc gián tiếp cần nhưng chưa cài: {n}" for n in missing_indirect]
    return "\n".join(lines) + "\n"


def java_version() -> str | None:
    try:
        out = subprocess.run(["java", "-version"], capture_output=True, text=True, timeout=15)
        return (out.stderr or out.stdout).splitlines()[0].strip() or None
    except (OSError, IndexError, subprocess.TimeoutExpired):
        return None


def docker_images(root: Path = ROOT) -> dict[str, str]:
    compose = root / "docker-compose.yml"
    out: dict[str, str] = {}
    if compose.is_file():
        service = None
        for line in compose.read_text(encoding="utf-8").splitlines():
            m = re.match(r"^  ([A-Za-z0-9_-]+):\s*$", line)
            if m:
                service = m.group(1)
            m = re.match(r"^\s+image:\s*(\S+)", line)
            if m and service:
                out[service] = m.group(1)
    return out


def connector_info(root: Path = ROOT) -> dict:
    jar = root / "jars" / "flink-sql-connector-kafka.jar"
    ver = root / "jars" / "flink-sql-connector-kafka.version"
    info = {"version": ver.read_text(encoding="utf-8").strip() if ver.is_file() else None, "sha256": None, "size_bytes": None}
    if jar.is_file():
        h = hashlib.sha256()
        with open(jar, "rb") as f:
            for chunk in iter(lambda: f.read(1 << 20), b""):
                h.update(chunk)
        info.update(sha256=h.hexdigest(), size_bytes=jar.stat().st_size)
    return info


def finbert_revision(model_name: str) -> str | None:
    """Mã commit của mô hình FinBERT đang nằm trong bộ nhớ đệm Hugging Face (None nếu chưa tải hoặc không có huggingface_hub)."""
    try:
        from huggingface_hub import scan_cache_dir
        for repo in scan_cache_dir().repos:
            if repo.repo_id == model_name:
                revs = sorted(repo.revisions, key=lambda r: r.last_modified, reverse=True)
                return revs[0].commit_hash if revs else None
    except Exception:                        # noqa: BLE001 - không có thư viện/bộ nhớ đệm: coi như chưa có
        return None
    return None


def package_version(name: str, get_dist=distribution) -> str | None:
    try:
        return get_dist(name).version
    except PackageNotFoundError:
        return None


def runtime_facts(root: Path = ROOT, get_dist=distribution, java=java_version, revision=finbert_revision) -> dict:
    model = "ProsusAI/finbert"
    try:
        sys.path.insert(0, str(root))
        from modules.sentiment import config as ncfg
        model = ncfg.FINBERT_NAME
    except Exception:                        # noqa: BLE001
        pass
    return {"created_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "lock_scope": SCOPE_NOTE,
            "python": sys.version.split()[0], "platform": platform.platform(), "java": java(),
            "packages": {n: package_version(n, get_dist) for n in ("apache-flink", "confluent-kafka", "alpaca-py", "pandas", "streamlit")},
            "flink_connector": connector_info(root), "docker_images": docker_images(root),
            "finbert": {"model": model, "revision": revision(model), "torch": package_version("torch", get_dist),
                        "transformers": package_version("transformers", get_dist)}}


def check(root: Path = ROOT, get_dist=distribution, java=java_version) -> list[str]:
    problems: list[str] = []
    lock, env = root / "requirements.lock.txt", root / "environment_lock.json"
    if not lock.is_file():
        return ["chưa có requirements.lock.txt (chạy `python scripts/freeze_lock.py`)"]
    locked = {m.group(1): m.group(2) for line in lock.read_text(encoding="utf-8").splitlines()
              if (m := re.match(r"([A-Za-z0-9_.\-]+)==(\S+)", line.strip()))}
    versions, _, _ = closure(direct_packages(root), get_dist)
    for k, v in versions.items():
        if k not in locked:
            problems.append(f"{k}: đang cài {v}, chưa có trong lock")
        elif locked[k] != v:
            problems.append(f"{k}: lock {locked[k]} ≠ đang cài {v}")
    for k in locked.keys() - versions.keys():
        problems.append(f"{k}: có trong lock nhưng không còn cần/không cài")
    if env.is_file():
        rec = json.loads(env.read_text(encoding="utf-8"))
        if rec.get("python") != sys.version.split()[0]:
            problems.append(f"Python: ghi nhận {rec.get('python')} ≠ đang chạy {sys.version.split()[0]}")
        if rec.get("java") != java():
            problems.append(f"Java: ghi nhận {rec.get('java')} ≠ {java()}")
        now = connector_info(root)
        if rec.get("flink_connector", {}).get("sha256") != now["sha256"]:
            problems.append("JAR connector: SHA-256 khác bản đã ghi nhận")
    else:
        problems.append("chưa có environment_lock.json")
    return problems


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--out", default=str(ROOT / "requirements.lock.txt"), help="Đường dẫn requirements.lock.txt")
    ap.add_argument("--env-out", default=str(ROOT / "environment_lock.json"), help="Đường dẫn environment_lock.json")
    args = ap.parse_args()
    if args.check:
        problems = check()
        print("\n".join(problems) or "ĐẠT: lock và bản ghi runtime khớp môi trường hiện tại.")
        return 1 if problems else 0
    direct = direct_packages()
    versions, miss_d, miss_i = closure(direct)
    Path(args.out).write_text(render_lock(versions, miss_d, miss_i, direct), encoding="utf-8")
    facts = runtime_facts()
    Path(args.env_out).write_text(json.dumps(facts, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Đã ghi {args.out} ({len(versions)} gói, gồm gián tiếp) và {args.env_out}.")
    gaps = [n for n, ok in (("Java", facts["java"]), ("JAR connector", facts["flink_connector"]["sha256"]),
                            ("FinBERT revision", facts["finbert"]["revision"])) if not ok]
    if miss_d or miss_i or gaps:
        parts = [f"gói trực tiếp chưa cài {', '.join(miss_d)}" if miss_d else "", f"phụ thuộc chưa cài {', '.join(miss_i)}" if miss_i else "",
                 f"chưa có {', '.join(gaps)}" if gaps else ""]
        print("Chưa đầy đủ: " + "; ".join(p for p in parts if p) + ". handover_check sẽ báo THIẾU cho tới khi đủ.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
