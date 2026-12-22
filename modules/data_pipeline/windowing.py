"""Gom giao dịch theo Tumbling Window bằng Python thuần.

Dùng cho 3 việc:
  1. Làm "đáp án chuẩn" để kiểm tra kết quả của job Flink (mục 3.6 báo cáo).
  2. Chế độ dự phòng khi chưa cài được PyFlink/Redpanda (chạy offline).
  3. Unit test.

Ngữ nghĩa giống job Flink:
  - Cửa sổ cố định [start, end), căn theo epoch (ví dụ 14:31:00 - 14:32:00 UTC).
  - price = giá giao dịch cuối cùng trong cửa sổ (close), theo thứ tự thời gian sự kiện.
  - volume = tổng size.
  - timestamp (đầu ra CSV) = thời điểm KẾT THÚC cửa sổ, UTC.
"""
from __future__ import annotations

import csv
from collections import defaultdict
from pathlib import Path
from typing import Iterable

from modules.data_pipeline import config as cfg


def window_bounds(event_ms: int, window_seconds: int) -> tuple[int, int]:
    size = window_seconds * 1000
    start = (event_ms // size) * size
    return start, start + size


def aggregate(trades: Iterable[dict], window_seconds: int = cfg.WINDOW_SECONDS) -> list[dict]:
    """trades: dict có symbol, event_ms, price, size (và tuỳ chọn ingest_ms, data_source, run_id).

    Khóa nhóm là (symbol, cửa sổ) và KHÔNG gồm run_id: nếu Producer khởi động lại giữa một cửa sổ thì giao dịch của
    các lần chạy vẫn gộp thành MỘT dòng cho cửa sổ đó (đúng khóa chính (symbol, timestamp) của SQLite). Dòng kết quả
    mang run_id/data_source của giao dịch cuối cửa sổ và `run_count` = số run_id khác nhau (run_count > 1 nghĩa là
    cửa sổ trải qua một lần khởi động lại Producer).
    """
    groups: dict[tuple[str, int], list[dict]] = defaultdict(list)
    for t in trades:
        start, _ = window_bounds(int(t["event_ms"]), window_seconds)
        groups[(t["symbol"], start)].append(t)

    def _text(value) -> str:
        return value if isinstance(value, str) and value else "legacy"

    out = []
    for (symbol, start), items in groups.items():
        # Thứ tự: thời gian sự kiện, rồi mã giao dịch của sàn, rồi số thứ tự của Producer, cuối cùng thời gian nhận.
        # Hai giao dịch cùng event_ms (cùng mili giây) vì thế không còn bị xếp tuỳ ý khi xác định giá đóng/mở cửa.
        items.sort(key=lambda x: (int(x["event_ms"]), int(x.get("trade_id") or 0), int(x.get("seq") or 0),
                                  int(x.get("ingest_ms", x["event_ms"]))))
        prices = [float(i["price"]) for i in items]
        last = items[-1]
        out.append(
            {
                "symbol": symbol,
                "data_source": _text(last.get("data_source")),
                "run_id": _text(last.get("run_id")),
                "run_count": len({_text(i.get("run_id")) for i in items}),
                "window_start_ms": start,
                "window_end_ms": start + window_seconds * 1000,
                "open": prices[0],
                "high": max(prices),
                "low": min(prices),
                "close": prices[-1],
                "volume": int(sum(int(i["size"]) for i in items)),
                "trade_count": len(items),
                "last_event_ms": int(last["event_ms"]),
                "last_ingest_ms": int(last.get("ingest_ms", last["event_ms"])),
            }
        )
    out.sort(key=lambda r: (r["window_end_ms"], r["symbol"]))
    return out


def to_contract_row(rec: dict) -> dict:
    """Bản ghi đã gom -> dòng CSV; bốn cột đầu là hợp đồng III.B."""
    return {
        "symbol": rec["symbol"],
        "timestamp": cfg.iso_z(rec["window_end_ms"]),
        "price": f'{rec["close"]:.4f}'.rstrip("0").rstrip("."),
        "volume": rec["volume"],
        "data_source": rec.get("data_source", "legacy"),
        "run_id": rec.get("run_id", "legacy"),
        "trade_count": rec["trade_count"],
    }


def write_contract_csv(records: list[dict], path: Path = cfg.PROCESSED_CSV) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cfg.CSV_COLUMNS)
        w.writeheader()
        for r in records:
            w.writerow(to_contract_row(r))


def read_raw_csv(path: Path) -> list[dict]:
    """Đọc file giao dịch thô: symbol,timestamp,price,size (timestamp dạng ISO Z)."""
    from datetime import datetime

    rows = []
    with open(path, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            ts = datetime.fromisoformat(r["timestamp"].replace("Z", "+00:00"))
            rows.append(
                {
                    "symbol": r["symbol"],
                    "event_ms": int(ts.timestamp() * 1000),
                    "price": float(r["price"]),
                    "size": int(r["size"]),
                    "data_source": "live",
                    "run_id": "legacy",
                }
            )
    return rows


if __name__ == "__main__":
    import argparse

    ap = argparse.ArgumentParser(description="Aggregate Alpaca trade CSV into windows.")
    ap.add_argument("--input", type=Path, required=True)
    ap.add_argument("--output", type=Path, default=cfg.PROCESSED_CSV)
    ap.add_argument("--window", type=int, default=cfg.WINDOW_SECONDS)
    args = ap.parse_args()
    recs = aggregate(read_raw_csv(args.input), args.window)
    write_contract_csv(recs, args.output)
    print(f"Đã ghi {len(recs)} dòng vào {args.output}")
