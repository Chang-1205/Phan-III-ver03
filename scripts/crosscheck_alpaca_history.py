"""Đối chiếu ĐỘC LẬP kết quả pipeline với dữ liệu lịch sử của Alpaca (theo hướng dẫn Historical Data của alpaca-py).

    python scripts/crosscheck_alpaca_history.py --since 2026-12-19T14:35:00Z --until 2026-12-19T15:35:00Z
    python scripts/crosscheck_alpaca_history.py --since ... --until ... --trades --symbol AAPL   # thêm kiểm tra theo trade_id

Chạy SAU phiên Live, dùng cùng khóa Alpaca trong .env (khóa dữ liệu dùng chung với khóa paper trading). Gói Basic (miễn phí)
chỉ có feed IEX và giới hạn 200 lời gọi API/phút, nên script chỉ dùng feed IEX và phân trang theo lô.

1. Nến 1 phút (`StockBarsRequest`, TimeFrame.Minute, feed=IEX): so open/high/low/close/volume/trade_count của mỗi cửa sổ
   pipeline (SQLite `agg_prices`, nhãn là thời điểm KẾT THÚC cửa sổ) với nến Alpaca (nhãn là thời điểm BẮT ĐẦU).
2. (tuỳ chọn) Giao dịch lịch sử (`StockTradesRequest`): đối chiếu tập `trade_id` đã bắt được trong `raw_trades.csv` với tập
   giao dịch Alpaca lưu cho cùng khoảng thời gian => tỷ lệ bắt giao dịch của Producer.

Lưu ý khi diễn giải: nến của Alpaca loại một số điều kiện giao dịch (trường `conditions`, ví dụ giao dịch ngoài phiên), còn
WebSocket thời gian thực đưa mọi giao dịch IEX; vì vậy lệch nhỏ ở volume/trade_count là bình thường, còn lệch lớn ở
open/close mới đáng nghi. Dữ liệu lịch sử IEX có thể cập nhật muộn vài phút sau phiên.
"""
from __future__ import annotations

import argparse
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

FIELDS = ["open", "high", "low", "close", "volume", "trade_count"]
PRICE_TOL = 0.011          # coi là khớp nếu giá lệch <= 1 cent (làm tròn)


def to_utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def compare_bars(ours: pd.DataFrame, theirs: pd.DataFrame, window_seconds: int = 60) -> dict:
    """ours: cột symbol, timestamp(kết thúc cửa sổ, UTC), open/high/low/close/volume/trade_count (đã đổi tên từ agg_prices).
    theirs: cột symbol, timestamp(BẮT ĐẦU nến), open/high/low/close/volume/trade_count. Trả về thống kê khớp theo từng trường."""
    a = ours.copy()
    a["start"] = pd.to_datetime(a["timestamp"], utc=True) - pd.Timedelta(seconds=window_seconds)
    b = theirs.copy()
    b["start"] = pd.to_datetime(b["timestamp"], utc=True)
    m = a.merge(b, on=["symbol", "start"], how="outer", suffixes=("_ours", "_alpaca"), indicator=True)
    both = m[m["_merge"] == "both"]
    out = {"windows_ours": int(len(a)), "bars_alpaca": int(len(b)), "matched_windows": int(len(both)),
           "only_ours": int((m["_merge"] == "left_only").sum()), "only_alpaca": int((m["_merge"] == "right_only").sum()),
           "fields": {}}
    for f in FIELDS:
        x, y = both[f + "_ours"].astype(float), both[f + "_alpaca"].astype(float)
        diff = (x - y).abs()
        exact = (diff <= (PRICE_TOL if f in {"open", "high", "low", "close"} else 0.0)).mean() if len(both) else float("nan")
        rel = (diff / y.replace(0, float("nan"))).median() if len(both) else float("nan")
        out["fields"][f] = {"match_rate": float(exact), "median_rel_diff": float(rel) if rel == rel else float("nan"),
                            "max_abs_diff": float(diff.max()) if len(both) else float("nan")}
    return out


def compare_trade_ids(captured: pd.DataFrame, alpaca_ids: set[int], symbol: str) -> dict:
    """captured: raw_trades.csv đã lọc (symbol, trade_id). Tỷ lệ giao dịch Alpaca mà Producer đã bắt được."""
    ours = set(captured.loc[captured["symbol"] == symbol, "trade_id"].astype("int64")) - {0}
    return {"symbol": symbol, "alpaca_trades": len(alpaca_ids), "captured": len(ours & alpaca_ids),
            "missed": len(alpaca_ids - ours), "extra_not_in_alpaca": len(ours - alpaca_ids),
            "capture_rate": (len(ours & alpaca_ids) / len(alpaca_ids)) if alpaca_ids else float("nan")}


def fetch_bars(client, symbols, start: datetime, end: datetime) -> pd.DataFrame:
    from alpaca.data.enums import DataFeed
    from alpaca.data.requests import StockBarsRequest
    from alpaca.data.timeframe import TimeFrame

    req = StockBarsRequest(symbol_or_symbols=list(symbols), timeframe=TimeFrame.Minute, start=start, end=end, feed=DataFeed.IEX)
    df = client.get_stock_bars(req).df
    return df.reset_index()[["symbol", "timestamp", *FIELDS]] if not df.empty else pd.DataFrame(columns=["symbol", "timestamp", *FIELDS])


def fetch_trade_ids(client, symbol: str, start: datetime, end: datetime) -> set[int]:
    from alpaca.data.enums import DataFeed
    from alpaca.data.requests import StockTradesRequest

    req = StockTradesRequest(symbol_or_symbols=symbol, start=start, end=end, feed=DataFeed.IEX, limit=10000)
    df = client.get_stock_trades(req).df
    return set(df["id"].astype("int64")) if not df.empty else set()


def load_ours(since: datetime, until: datetime) -> pd.DataFrame:
    from modules.data_pipeline import config as cfg
    with sqlite3.connect(cfg.SQLITE_PATH) as con:
        df = pd.read_sql_query("SELECT symbol, timestamp, open, high, low, price AS close, volume, trade_count FROM agg_prices "
                               "WHERE data_source = 'live'", con)
    ts = pd.to_datetime(df["timestamp"], utc=True)
    return df[(ts > since) & (ts <= until)]


def render(res: dict) -> list[str]:
    lines = [f"Cửa sổ pipeline: {res['windows_ours']}; nến Alpaca: {res['bars_alpaca']}; khớp khoá (mã, phút): {res['matched_windows']}; "
             f"chỉ có ở pipeline: {res['only_ours']}; chỉ có ở Alpaca: {res['only_alpaca']}",
             "| Trường | Tỷ lệ khớp | Lệch tương đối trung vị | Lệch tuyệt đối lớn nhất |", "|---|---|---|---|"]
    for f, v in res["fields"].items():
        lines.append(f"| {f} | {v['match_rate'] * 100:.1f}% | {v['median_rel_diff']:.5f} | {v['max_abs_diff']:.4g} |")
    return lines


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--since", required=True, help="Mốc UTC bắt đầu, ví dụ 2026-12-19T14:35:00Z")
    ap.add_argument("--until", required=True, help="Mốc UTC kết thúc")
    ap.add_argument("--trades", action="store_true", help="Thêm đối chiếu theo trade_id (cần --symbol)")
    ap.add_argument("--symbol", help="Mã để đối chiếu trade_id")
    args = ap.parse_args()
    from alpaca.data.historical import StockHistoricalDataClient

    from modules.data_pipeline import config as cfg
    if not (cfg.ALPACA_API_KEY and cfg.ALPACA_API_SECRET):
        print("LỖI: chưa điền ALPACA_API_KEY/ALPACA_API_SECRET trong .env")
        return 1
    since, until = to_utc(args.since), to_utc(args.until)
    client = StockHistoricalDataClient(cfg.ALPACA_API_KEY, cfg.ALPACA_API_SECRET)
    ours = load_ours(since, until)
    theirs = fetch_bars(client, sorted(set(ours["symbol"])) or cfg.SYMBOLS, since, until)
    print("\n".join(render(compare_bars(ours, theirs, cfg.WINDOW_SECONDS))))
    if args.trades:
        if not args.symbol:
            print("LỖI: --trades cần --symbol")
            return 1
        from modules.data_pipeline.evaluate_pipeline import load_raw
        raw = load_raw(int(since.timestamp() * 1000), None, "live")
        raw = raw[raw["event_ms"] <= int(until.timestamp() * 1000)]
        res = compare_trade_ids(raw, fetch_trade_ids(client, args.symbol, since, until), args.symbol)
        print(f"\n{args.symbol}: Alpaca lưu {res['alpaca_trades']:,} giao dịch; Producer bắt được {res['captured']:,} "
              f"({res['capture_rate'] * 100:.2f}%); bỏ lỡ {res['missed']:,}; có ở ta nhưng không có ở Alpaca {res['extra_not_in_alpaca']:,}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
