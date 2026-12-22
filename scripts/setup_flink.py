"""Cài và kiểm tra Kafka SQL connector JAR cho PyFlink.

    python scripts/setup_flink.py             # chỉ tải nếu CHƯA có JAR; có JAR rồi thì giữ nguyên và chỉ kiểm tra
    python scripts/setup_flink.py --force     # tải lại và ghi đè JAR hiện có
    python scripts/setup_flink.py --check     # kiểm tra, không tải: JAR + PyFlink khớp + Flink khởi động + nạp được connector Kafka

Phiên bản CỐ ĐỊNH: flink-sql-connector-kafka 5.1.0-2.3, dùng với apache-flink 2.3.x. Script KHÔNG tự lùi sang phiên bản
khác: nếu Maven Central không có artifact (HTTP 404) hoặc SHA-1 sai thì báo lỗi và dừng để bạn quyết định.
JAR đã có sẵn trên máy (từ bản phát triển ban đầu) không bị ghi đè; `--check` cho biết nó có nạp được hay không và
cảnh báo nếu phiên bản ghi trong jars/flink-sql-connector-kafka.version khác phiên bản cố định.
"""
from __future__ import annotations

import argparse
import hashlib
import sys
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FLINK_LINE = "2.3"                    # dòng Flink tương thích với CONNECTOR_VERSION (hậu tố -2.3)
CONNECTOR_VERSION = "5.1.0-2.3"
MAVEN = "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka"
JAR_PATH = ROOT / "jars" / "flink-sql-connector-kafka.jar"
VERSION_FILE = ROOT / "jars" / "flink-sql-connector-kafka.version"


def jar_url(version: str = CONNECTOR_VERSION) -> str:
    return f"{MAVEN}/{version}/flink-sql-connector-kafka-{version}.jar"


def fetch(url: str, timeout: float = 120.0) -> bytes:
    with urllib.request.urlopen(url, timeout=timeout) as resp:  # noqa: S310 - URL cố định tới Maven Central
        return resp.read()


def sha1_of(data: bytes) -> str:
    return hashlib.sha1(data).hexdigest()  # noqa: S324 - Maven Central công bố SHA-1; dùng để kiểm tra toàn vẹn


def download(version: str = CONNECTOR_VERSION, dest: Path = JAR_PATH, fetcher=fetch) -> Path:
    url = jar_url(version)
    expected = fetcher(url + ".sha1").decode("ascii").split()[0].strip().lower()
    data = fetcher(url)
    actual = sha1_of(data)
    if actual != expected:
        raise RuntimeError(f"SHA-1 không khớp cho {url}: tải về {actual}, Maven công bố {expected}")
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(data)
    dest.with_suffix(".version").write_text(f"{version}\n", encoding="utf-8")
    return dest


def installed_connector_version() -> str | None:
    return VERSION_FILE.read_text(encoding="utf-8").strip() if VERSION_FILE.is_file() else None


def installed_flink_version() -> str | None:
    try:
        from importlib.metadata import version
        return version("apache-flink")
    except Exception:  # noqa: BLE001
        return None


def check(jar: Path = JAR_PATH) -> list[tuple[str, bool, str]]:
    """Kiểm tra theo thứ tự: JAR tồn tại -> đúng phiên bản PyFlink -> Flink khởi động -> nạp connector Kafka."""
    results: list[tuple[str, bool, str]] = []
    ok = jar.is_file() and jar.stat().st_size > 1_000_000
    results.append(("JAR tồn tại", ok, f"{jar} (connector {installed_connector_version() or 'không rõ phiên bản'})"
                    if ok else f"thiếu {jar}: chạy `python scripts/setup_flink.py`"))
    ver = installed_flink_version()
    results.append((f"apache-flink thuộc dòng {FLINK_LINE}.x (khớp hậu tố -{FLINK_LINE} của connector)",
                    bool(ver) and ver.startswith(FLINK_LINE + "."), f"đang cài: {ver}"))
    recorded = installed_connector_version()
    if recorded is not None:
        results.append((f"Phiên bản connector ghi nhận == {CONNECTOR_VERSION}", recorded == CONNECTOR_VERSION,
                        f"ghi nhận: {recorded}" + ("" if recorded == CONNECTOR_VERSION else
                                                   "; JAR này không phải bản cố định, chạy với --force nếu muốn thay")))
    if not ok or ver is None:
        return results
    try:
        from pyflink.table import EnvironmentSettings, TableEnvironment
        t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
        t_env.get_config().set("pipeline.jars", jar.resolve().as_uri())
        results.append(("Flink khởi động", True, "TableEnvironment tạo được"))
        t_env.execute_sql(
            "CREATE TABLE _probe (a STRING) WITH ('connector'='kafka','topic'='_probe',"
            "'properties.bootstrap.servers'='localhost:1','scan.startup.mode'='latest-offset','format'='json')")
        t_env.sql_query("SELECT a FROM _probe").explain()   # buộc Flink tìm factory 'kafka' trong JAR; không kết nối broker
        results.append(("Nạp được connector Kafka từ JAR", True, "factory 'kafka' + format 'json' được tìm thấy"))
    except Exception as exc:  # noqa: BLE001
        results.append(("Flink/connector", False, f"{type(exc).__name__}: {str(exc)[:300]}"))
    return results


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--check", action="store_true", help="Chỉ kiểm tra, không tải")
    ap.add_argument("--force", action="store_true", help="Tải lại và ghi đè JAR đang có")
    args = ap.parse_args()
    if not args.check:
        if JAR_PATH.is_file() and not args.force:
            print(f"Đã có {JAR_PATH.name} (connector {installed_connector_version() or 'không rõ phiên bản'}); giữ nguyên. "
                  "Dùng --force để tải lại.")
        else:
            try:
                path = download(CONNECTOR_VERSION)
                print(f"Đã tải connector {CONNECTOR_VERSION}: {path} ({path.stat().st_size / 1e6:.1f} MB), SHA-1 khớp Maven Central.")
            except (urllib.error.URLError, RuntimeError, OSError) as exc:
                print(f"Không tải được JAR {CONNECTOR_VERSION}: {exc}\nKhông tự lùi phiên bản. Tải thủ công: "
                      f"{jar_url(CONNECTOR_VERSION)} -> {JAR_PATH} rồi chạy --check.", file=sys.stderr)
                return 1
    failed = False
    for name, ok, detail in check():
        failed |= not ok
        print(f"{'ĐẠT ' if ok else 'LỖI '} {name}: {detail}")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
