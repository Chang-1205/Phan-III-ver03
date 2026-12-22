"""Cô lập mọi file mà test có thể ghi: không bao giờ đụng vào thư mục data/ thật của dự án.

Trước đây test Producer/Collector ghi `data/stock/producer_status.json`, `data/news/source_log.jsonl`... vào thư mục
làm việc thật, nên trạng thái giả lọt vào bản bàn giao và có thể bị dashboard/e2e_report đọc nhầm là lần chạy thật.
"""
from __future__ import annotations

import os
from pathlib import Path

os.environ.setdefault("SYMBOLS", "AAPL,MSFT,NVDA,TSLA,AMZN")  # mã mẫu chỉ dùng cho kiểm thử

import pytest

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
# File ĐẦU VÀO chỉ đọc nằm trong data/: giữ nguyên đường dẫn thật.
READ_ONLY_INPUTS = {"GOLD_MINI_CSV", "GOLD_LABELED_CSV"}


def _snapshot() -> dict[str, tuple[int, int]]:
    """Ảnh chụp (kích thước, mtime ns) của mọi file dưới data/, trừ thư mục lưu trữ chỉ đọc."""
    snap: dict[str, tuple[int, int]] = {}
    if DATA.exists():
        for p in DATA.rglob("*"):
            if p.is_file() and "archive" not in p.relative_to(DATA).parts:
                st = p.stat()
                snap[str(p.relative_to(ROOT))] = (st.st_size, st.st_mtime_ns)
    return snap


@pytest.fixture(autouse=True)
def _isolate_data_dir(tmp_path, monkeypatch):
    """Mỗi test: mọi đường dẫn Path dưới data/ trong hai module cấu hình được trỏ sang thư mục tạm."""
    from modules.data_pipeline import config as acfg
    from modules.sentiment import config as ncfg

    sandbox = tmp_path / "_data_sandbox"
    for module in (acfg, ncfg):
        for name, value in list(vars(module).items()):
            if not name.isupper() or not isinstance(value, Path) or name in READ_ONLY_INPUTS:
                continue
            try:
                rel = value.relative_to(DATA)
            except ValueError:
                continue
            target = sandbox / rel
            if not target.suffix:                       # thư mục
                target.mkdir(parents=True, exist_ok=True)
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
            monkeypatch.setattr(module, name, target)
    yield


@pytest.fixture(scope="session", autouse=True)
def _data_dir_must_stay_untouched():
    """Chốt chặn: nếu bất kỳ test nào làm thay đổi data/ thật thì cả phiên pytest báo lỗi."""
    before = _snapshot()
    yield
    after = _snapshot()
    changed = sorted(k for k in set(before) | set(after) if before.get(k) != after.get(k))
    assert not changed, "Test làm thay đổi thư mục data/ thật (phải ghi vào tmp_path): " + ", ".join(changed)
