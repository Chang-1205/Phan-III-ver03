"""Logic trạng thái/độ tươi dữ liệu cho dashboard (tách khỏi Streamlit để kiểm thử được).

Dashboard dùng các hàm này để (1) báo dữ liệu còn mới hay đã cũ, (2) nêu rõ mã nào đang thiếu dữ liệu
thay vì để biểu đồ trống, (3) cảnh báo khi số mã không đúng yêu cầu thực nghiệm.
"""
from __future__ import annotations


def humanize_age(age_s: float | None) -> str:
    if age_s is None:
        return "chưa có"
    if age_s < 90:
        return f"{age_s:.0f} giây trước"
    if age_s < 5400:
        return f"{age_s / 60:.0f} phút trước"
    return f"{age_s / 3600:.1f} giờ trước"


def data_freshness(last_ms: int | None, now_ms: int, window_seconds: int, feeding: bool,
                   stale_windows: int = 3) -> tuple[str, str]:
    """Trả về (mức, mô tả): 'none' chưa có dữ liệu, 'fresh', 'stale' (đang chạy nhưng dữ liệu quá cũ), 'idle'.

    - fresh : dữ liệu mới nhất không quá `stale_windows` cửa sổ.
    - stale : nguồn vẫn đang nhận giao dịch (feeding=True) mà dữ liệu cũ hơn ngưỡng: nghi ngờ Flink/Consumer dừng.
    - idle  : dữ liệu cũ nhưng nguồn không nhận giao dịch (ngoài giờ giao dịch/đã dừng): bình thường.
    """
    if not last_ms:
        return "none", "Chưa có dữ liệu"
    age = max(0.0, (now_ms - last_ms) / 1000)
    text = f"Cập nhật {humanize_age(age)}"
    if age <= window_seconds * stale_windows:
        return "fresh", text
    if feeding:
        return "stale", text + f" — quá {stale_windows} cửa sổ dù nguồn đang nhận giao dịch: kiểm tra Flink/Consumer"
    return "idle", text + " — nguồn không nhận giao dịch mới (ngoài giờ giao dịch hoặc đã dừng)"


def symbol_coverage(present: list[str], configured: list[str]) -> dict:
    """Mã nào có/thiếu dữ liệu so với danh sách cấu hình; mã lạ nằm ngoài danh sách cấu hình."""
    present_set, conf = set(present), list(configured)
    return {
        "missing": [s for s in conf if s not in present_set],
        "unexpected": sorted(present_set - set(conf)),
        "covered": [s for s in conf if s in present_set],
    }


def symbol_count_problem(configured: list[str], required: int) -> str | None:
    if required and len(set(configured)) != required:
        return (f"Danh sách mã hiện có {len(set(configured))} mã nhưng thực nghiệm chính thức yêu cầu đúng "
                f"{required}. Sửa SYMBOLS trong .env trước khi thu thập số liệu cho báo cáo.")
    return None


def display_path(path, root=None) -> str:
    """Đường dẫn để hiển thị: tương đối so với thư mục dự án nếu nằm trong đó, ngược lại giữ nguyên (ví dụ thư mục diễn tập)."""
    from pathlib import Path
    from modules.data_pipeline import config as cfg
    p, base = Path(path), Path(root) if root else cfg.ROOT
    try:
        return str(p.relative_to(base))
    except ValueError:
        return str(p)
