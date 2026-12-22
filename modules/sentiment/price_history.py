"""(Tuỳ chọn, mở rộng) Tải giá NGÀY của các mã trong SYMBOLS từ Alpaca (feed IEX) để phân tích dài hạn.

Dữ liệu cửa sổ 1 phút của III.A chỉ dài vài chục phút nên chưa đủ mẫu để kiểm định thống kê.
Giá ngày cho phép ghép hàng trăm tin tức với biến động giá nhiều ngày.

Chạy: python -m modules.sentiment.price_history --days 60   -> data/news/daily_bars.csv
"""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone

import pandas as pd
import requests

from modules.sentiment import config as cfg

BARS_URL = "https://data.alpaca.markets/v2/stocks/bars"


def fetch_daily_bars(symbols: list[str], days: int = 60, timeout: float = 20.0) -> pd.DataFrame:
    if not cfg.ALPACA_API_KEY or not cfg.ALPACA_API_SECRET:
        raise RuntimeError("Thiếu ALPACA_API_KEY / ALPACA_API_SECRET trong .env")
    headers = {"APCA-API-KEY-ID": cfg.ALPACA_API_KEY, "APCA-API-SECRET-KEY": cfg.ALPACA_API_SECRET}
    end = datetime.now(timezone.utc) - timedelta(minutes=20)  # tránh vùng dữ liệu quá mới
    params = {"symbols": ",".join(symbols), "timeframe": "1Day", "feed": "iex", "adjustment": "all",
              "start": cfg.iso_z(end - timedelta(days=days)), "end": cfg.iso_z(end), "limit": 10000}
    rows: list[dict] = []
    while True:
        r = requests.get(BARS_URL, headers=headers, params=params, timeout=timeout)
        r.raise_for_status()
        data = r.json()
        for sym, bars in (data.get("bars") or {}).items():
            for b in bars:
                rows.append({"symbol": sym, "date": b["t"][:10], "open": b["o"], "high": b["h"],
                             "low": b["l"], "close": b["c"], "volume": b["v"]})
        if not data.get("next_page_token"):
            break
        params["page_token"] = data["next_page_token"]
    return pd.DataFrame(rows).sort_values(["symbol", "date"]).reset_index(drop=True)


def main() -> None:
    ap = argparse.ArgumentParser(description="Download Alpaca daily prices -> data/news/daily_bars.csv")
    ap.add_argument("--days", type=int, default=60)
    args = ap.parse_args()
    df = fetch_daily_bars(cfg.SYMBOLS, args.days)
    df.to_csv(cfg.DAILY_BARS_CSV, index=False)
    print(f"Đã ghi {len(df)} dòng vào {cfg.DAILY_BARS_CSV}")


if __name__ == "__main__":
    main()
