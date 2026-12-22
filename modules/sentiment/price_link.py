"""Kết hợp cảm xúc tin tức với biến động giá (mục 4.5 và 4.6).

Đầu vào chính là bảng SQLite agg_prices của III.A; CSV chuẩn hóa chỉ là fallback
để tích hợp với máy khác hoặc dữ liệu đã xuất.

Ba cách nhìn, từ cụ thể đến tổng quát:
1. Nghiên cứu sự kiện (event study): với mỗi tin, đo mức thay đổi giá của mã đó
   trong k cửa sổ kế tiếp, trừ đi mức thay đổi trung bình của nhóm cổ phiếu so sánh
   (các mã còn lại trong danh sách). Đây là lợi suất điều chỉnh theo nhóm so sánh,
   KHÔNG phải lợi suất vượt thị trường. Nhóm cổ phiếu công nghệ có thể tương quan
   cao nên chỉ loại được một phần biến động chung của chính nhóm đó.
2. Chỉ số cảm xúc tích luỹ: tổng điểm các tin gần đây, tin càng cũ càng giảm
   trọng số. Chỉ số tại cuối mỗi cửa sổ được dùng để phân tích mối liên hệ với
   biến động giá của cửa sổ kế tiếp; đây không phải mô hình dự báo giá.
3. Phân tích theo ngày (cần giá ngày, xem price_history.py): cho phép có nhiều
   mẫu hơn, nhưng vẫn cần lưu ý thời điểm tin được công bố so với giờ đóng cửa.

Các kiểm định sử dụng hoán vị ngẫu nhiên (permutation test), không bắt buộc scipy.
Đây là phân tích thăm dò: với dữ liệu ngắn, kết quả chỉ mang tính minh họa phương
pháp, không dùng để kết luận quan hệ nhân quả hoặc khẳng định khả năng dự báo.
"""

from __future__ import annotations

import logging
import math
import sqlite3
from pathlib import Path

import numpy as np
import pandas as pd

from modules.sentiment import config as cfg


W = cfg.WINDOW_SECONDS
log = logging.getLogger("price_link")


# ---------------------------------------------------------------------------
# Đọc và chuẩn hóa dữ liệu giá
# ---------------------------------------------------------------------------

def _filter_live_prices(
    df: pd.DataFrame,
    *,
    data_source: str | None = "live",
    require_source: bool = False,
    source: Path | str = "",
) -> pd.DataFrame:
    """Giữ đúng nguồn dữ liệu (mặc định chỉ `live`) để Replay/legacy không lọt vào phân tích."""
    if not data_source:
        return df

    target = data_source.strip().lower()

    if "data_source" not in df.columns:
        if require_source:
            log.warning(
                "Dữ liệu giá %s thiếu cột data_source; không thể xác minh nguồn '%s' nên bỏ qua.",
                source,
                target,
            )
            return df.iloc[0:0].copy()
        return df

    mask = (
        df["data_source"]
        .astype(str)
        .str.strip()
        .str.lower()
        .eq(target)
    )
    return df[mask].copy()


def _filter_time_range(
    df: pd.DataFrame,
    since: str | pd.Timestamp | None = None,
    until: str | pd.Timestamp | None = None,
) -> pd.DataFrame:
    """Lọc khoảng thời gian nửa mở [since, until) theo UTC."""
    if df.empty:
        return df
    out = df
    if since is not None:
        since_ts = pd.to_datetime(since, utc=True, errors="coerce")
        if pd.notna(since_ts):
            out = out[out["timestamp"] >= since_ts]
    if until is not None:
        until_ts = pd.to_datetime(until, utc=True, errors="coerce")
        if pd.notna(until_ts):
            out = out[out["timestamp"] < until_ts]
    return out.reset_index(drop=True)


def load_prices(
    path: Path | None = None,
    data_source: str | None = "live",
    since: str | pd.Timestamp | None = None,
    until: str | pd.Timestamp | None = None,
) -> pd.DataFrame:
    """Đọc giá từ SQLite; nếu không có bảng thì dùng CSV chuẩn hóa.

    SQLite agg_prices là nguồn dữ liệu chính của III.A.
    CSV chỉ là phương án dự phòng khi tích hợp hoặc chuyển dữ liệu giữa máy.
    Mặc định chỉ lấy `data_source='live'` để bảo đảm dữ liệu Replay/legacy
    không lọt vào phân tích.
    """
    empty_cols = ["symbol", "timestamp", "price", "volume"]
    since_iso = (
        pd.to_datetime(since, utc=True).strftime("%Y-%m-%dT%H:%M:%SZ")
        if since is not None
        else None
    )
    until_iso = (
        pd.to_datetime(until, utc=True).strftime("%Y-%m-%dT%H:%M:%SZ")
        if until is not None
        else None
    )

    if path is None and cfg.PRICES_DB.exists():
        with sqlite3.connect(cfg.PRICES_DB, timeout=5) as con:
            table = con.execute(
                "SELECT 1 FROM sqlite_master "
                "WHERE type='table' AND name='agg_prices'"
            ).fetchone()

            if table:
                cols = {
                    row[1]
                    for row in con.execute("PRAGMA table_info(agg_prices)")
                }
                if data_source and "data_source" not in cols:
                    log.warning(
                        "Bảng agg_prices trong %s chưa có cột data_source; "
                        "không thể xác minh nguồn '%s' nên trả về rỗng.",
                        cfg.PRICES_DB,
                        data_source,
                    )
                    return pd.DataFrame(columns=empty_cols)

                clauses, args = [], []
                if data_source:
                    clauses.append("LOWER(TRIM(data_source)) = ?")
                    args.append(data_source.strip().lower())
                if since_iso:
                    lo_sql = (pd.to_datetime(since, utc=True) - pd.Timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
                    clauses.append("timestamp >= ?")
                    args.append(lo_sql)
                if until_iso:
                    hi_sql = (pd.to_datetime(until, utc=True) + pd.Timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
                    clauses.append("timestamp < ?")
                    args.append(hi_sql)

                select_cols = [
                    c for c in (
                        "symbol",
                        "timestamp",
                        "price",
                        "volume",
                        "data_source",
                        "run_id",
                        "trade_count",
                    )
                    if c in cols
                ]
                where = " WHERE " + " AND ".join(clauses) if clauses else ""
                query = f"SELECT {', '.join(select_cols)} FROM agg_prices{where}"
                try:
                    df = pd.read_sql_query(query, con, params=tuple(args))
                except pd.errors.DatabaseError as exc:
                    raise ValueError(
                        f"Không đọc được bảng SQLite giá: {exc}"
                    ) from exc

                df = _normalize_prices(df, cfg.PRICES_DB)
                df = _filter_live_prices(
                    df,
                    data_source=data_source,
                    require_source=bool(data_source),
                    source=cfg.PRICES_DB,
                )
                return _filter_time_range(df, since, until)

    p = path or cfg.PRICES_CSV

    if not Path(p).exists():
        return pd.DataFrame(columns=empty_cols)

    try:
        df = pd.read_csv(p)
    except (pd.errors.ParserError, pd.errors.EmptyDataError) as exc:
        raise ValueError(
            f"Không đọc được schema CSV giá tại {p}: {exc}"
        ) from exc

    required = {"symbol", "timestamp", "price", "volume"}
    missing = required - set(df.columns)

    if missing:
        raise ValueError(
            f"Dữ liệu giá thiếu cột bắt buộc tại {p}: "
            f"{', '.join(sorted(missing))}"
        )

    df = _normalize_prices(df, Path(p))
    df = _filter_live_prices(
        df,
        data_source=data_source,
        require_source=bool(data_source),
        source=Path(p),
    )
    return _filter_time_range(df, since, until)


def _normalize_prices(
    df: pd.DataFrame,
    source: Path,
) -> pd.DataFrame:
    """Chuẩn hóa timestamp và loại bỏ các dòng giá không hợp lệ."""
    required = {"symbol", "timestamp", "price", "volume"}
    missing = required - set(df.columns)

    if missing:
        raise ValueError(
            f"Dữ liệu giá thiếu cột bắt buộc tại {source}: "
            f"{', '.join(sorted(missing))}"
        )

    df = df.copy()

    df["timestamp"] = pd.to_datetime(
        df["timestamp"],
        format="ISO8601",
        utc=True,
        errors="coerce",
    )

    invalid_timestamps = int(df["timestamp"].isna().sum())

    if invalid_timestamps:
        log.warning(
            "Bỏ qua %d dòng giá có timestamp không hợp lệ trong %s",
            invalid_timestamps,
            source,
        )

    df = df.dropna(subset=["timestamp"])
    df = df.drop_duplicates(["symbol", "timestamp"])

    return df.sort_values(
        ["timestamp", "symbol"]
    ).reset_index(drop=True)


def pivot_close(prices: pd.DataFrame) -> pd.DataFrame:
    """Chuyển bảng giá dạng dài thành ma trận giá đóng cửa theo timestamp."""
    if prices.empty:
        return pd.DataFrame()

    return (
        prices.pivot(
            index="timestamp",
            columns="symbol",
            values="price",
        )
        .sort_index()
    )


# ---------------------------------------------------------------------------
# Các hàm thống kê
# ---------------------------------------------------------------------------

def _rank_corr(x: np.ndarray, y: np.ndarray) -> float:
    """Tính tương quan Spearman bằng cách tương quan thứ hạng."""
    if len(x) < 3:
        return float("nan")

    rx = pd.Series(x).rank().to_numpy()
    ry = pd.Series(y).rank().to_numpy()

    if rx.std() == 0 or ry.std() == 0:
        return float("nan")

    return float(np.corrcoef(rx, ry)[0, 1])


def _pearson(x: np.ndarray, y: np.ndarray) -> float:
    """Tính tương quan Pearson."""
    if len(x) < 3 or np.std(x) == 0 or np.std(y) == 0:
        return float("nan")

    return float(np.corrcoef(x, y)[0, 1])


def correlation_stats(
    x,
    y,
    groups=None,
    n_perm: int = 5000,
    seed: int = 7,
) -> dict:
    """Pearson, Spearman và p-value hoán vị hai phía cho Spearman.

    Nếu có groups, chỉ hoán vị y bên trong từng nhóm. Trong chương trình,
    groups thường là mã cổ phiếu để hạn chế việc trộn dữ liệu giữa các mã.
    """
    x = np.asarray(x, dtype=float)
    y = np.asarray(y, dtype=float)

    ok = ~(np.isnan(x) | np.isnan(y))
    x = x[ok]
    y = y[ok]

    if groups is not None:
        g = np.asarray(groups)[ok]
    else:
        g = np.zeros(len(x), dtype=int)

    out = {
        "n": int(len(x)),
        "pearson": _pearson(x, y),
        "spearman": _rank_corr(x, y),
        "p_perm": float("nan"),
    }

    if len(x) < 5 or math.isnan(out["spearman"]):
        return out

    rng = np.random.default_rng(seed)
    idx = [
        np.where(g == key)[0]
        for key in np.unique(g)
    ]

    count = 0

    for _ in range(n_perm):
        yp = y.copy()

        for ii in idx:
            yp[ii] = y[rng.permutation(ii)]

        r = _rank_corr(x, yp)

        if (
            not math.isnan(r)
            and abs(r) >= abs(out["spearman"]) - 1e-12
        ):
            count += 1

    out["p_perm"] = (count + 1) / (n_perm + 1)

    return out


def binom_two_sided(k: int, n: int) -> float:
    """p-value nhị thức chính xác hai phía với giả thuyết p = 0.5."""
    if n == 0:
        return float("nan")

    tail = (
        sum(
            math.comb(n, i)
            for i in range(max(k, n - k), n + 1)
        )
        / 2 ** n
    )

    return min(1.0, 2 * tail)


# ---------------------------------------------------------------------------
# Cảm xúc theo cửa sổ thời gian
# ---------------------------------------------------------------------------

def bucket_sentiment(
    news: pd.DataFrame,
    window_seconds: int = W,
) -> pd.DataFrame:
    """Tính điểm cảm xúc trung bình theo mã và cửa sổ.

    Timestamp được gán về thời điểm kết thúc cửa sổ chứa tin, thống nhất
    với timestamp đầu ra của pipeline giá III.A.
    """
    columns = [
        "symbol",
        "timestamp",
        "mean_score",
        "n_news",
        "n_pos",
        "n_neg",
    ]

    if news.empty:
        return pd.DataFrame(columns=columns)

    d = news.copy()
    d["published_at"] = pd.to_datetime(
        d["published_at"],
        utc=True,
        errors="coerce",
    )
    d = d.dropna(subset=["published_at"])

    d["timestamp"] = (
        d["published_at"].dt.floor(f"{window_seconds}s")
        + pd.Timedelta(seconds=window_seconds)
    )

    grouped = d.groupby(["symbol", "timestamp"])

    return (
        grouped.agg(
            mean_score=("score", "mean"),
            n_news=("score", "size"),
            n_pos=(
                "label",
                lambda s: int((s == "positive").sum()),
            ),
            n_neg=(
                "label",
                lambda s: int((s == "negative").sum()),
            ),
        )
        .reset_index()
    )


def decayed_sentiment(
    news: pd.DataFrame,
    symbol: str,
    times,
    half_life_min: float = 30.0,
) -> np.ndarray:
    """Tính chỉ số cảm xúc tích lũy tại các thời điểm times.

    Chỉ sử dụng tin đã được công bố trước hoặc tại thời điểm tính.
    Tin càng cũ càng giảm trọng số theo chu kỳ bán rã half_life_min.
    """
    times = pd.DatetimeIndex(
        pd.to_datetime(times, utc=True)
    )

    sub = news[news["symbol"] == symbol].copy()

    if sub.empty or len(times) == 0:
        return np.zeros(len(times))

    if half_life_min <= 0:
        raise ValueError("half_life_min phải lớn hơn 0.")

    sub["published_at"] = pd.to_datetime(
        sub["published_at"],
        utc=True,
        errors="coerce",
    )
    sub = sub.dropna(subset=["published_at"])

    if sub.empty:
        return np.zeros(len(times))

    return _decay_matrix(
        sub["published_at"],
        sub["score"].to_numpy(dtype=float),
        times,
        half_life_min,
    )


def _decay_matrix(
    pub: pd.Series,
    scores: np.ndarray,
    times: pd.DatetimeIndex,
    half_life_min: float,
) -> np.ndarray:
    """Tính tổng điểm tin có trọng số suy giảm theo thời gian."""
    if half_life_min <= 0:
        raise ValueError("half_life_min phải lớn hơn 0.")

    pub = pd.to_datetime(pub, utc=True)
    times = pd.DatetimeIndex(pd.to_datetime(times, utc=True))

    epoch = pd.Timestamp("1970-01-01", tz="UTC")

    pub_seconds = (
        pub - epoch
    ).dt.total_seconds().to_numpy()

    event_seconds = np.asarray(
        (times - epoch).total_seconds()
    )

    age_min = (
        event_seconds[:, None] - pub_seconds[None, :]
    ) / 60.0

    weights = np.where(
        age_min >= 0,
        0.5 ** (
            np.clip(age_min, 0, None) / half_life_min
        ),
        0.0,
    )

    return weights @ scores


# ---------------------------------------------------------------------------
# 1. Event study: đối chiếu tin tức với biến động giá
# ---------------------------------------------------------------------------

def _ceil_window(
    timestamp: pd.Timestamp,
    window_seconds: int = W,
) -> pd.Timestamp:
    """Làm tròn timestamp lên mốc kết thúc cửa sổ kế tiếp hoặc hiện tại."""
    return timestamp.ceil(f"{window_seconds}s")


def event_study(
    news: pd.DataFrame,
    prices: pd.DataFrame,
    horizons=(1, 3, 5),
    baseline: str = "floor",
) -> pd.DataFrame:
    """Đo biến động giá sau tin và điều chỉnh theo nhóm cổ phiếu so sánh.

    Mỗi dòng kết quả tương ứng một tin x một chân trời k.

    Quy ước timestamp:
    - Timestamp giá là thời điểm kết thúc cửa sổ giá đã hoàn tất.
    - W là độ dài cửa sổ giá, mặc định lấy từ cfg.WINDOW_SECONDS.

    baseline="floor" (mặc định):
    - P0: giá đóng cửa tại mốc cửa sổ gần nhất không muộn hơn thời điểm tin.
    - Với chân trời k, thời điểm mục tiêu là published_at + k * W.
    - Pk: giá đóng cửa tại mốc cửa sổ đầu tiên không sớm hơn thời điểm mục tiêu.

    baseline="next":
    - P0: giá đóng cửa của cửa sổ đầy đủ đầu tiên kết thúc sau thời điểm tin.
    - Pk: giá đóng cửa tại k cửa sổ tiếp theo sau P0.

    ret:
        Phần trăm thay đổi giá của mã có tin từ P0 đến Pk.

    peer_ret:
        Trung bình phần trăm thay đổi giá của các mã còn lại trong cùng
        khoảng P0 đến Pk.

    excess:
        ret - peer_ret.

    excess là lợi suất điều chỉnh theo nhóm cổ phiếu so sánh, không phải
    lợi suất vượt thị trường. Nếu chỉ có một mã được theo dõi, peer_ret
    được đặt bằng 0 và excess bằng lợi suất thô.

    Không nội suy giá tại các timestamp bị thiếu. Nếu không có đúng mốc
    P0 hoặc Pk cần thiết thì bỏ qua cặp quan sát đó.
    """
    columns = [
        "news_id",
        "symbol",
        "published_at",
        "label",
        "score",
        "k",
        "ret",
        "peer_ret",
        "excess",
    ]

    if news.empty or prices.empty:
        return pd.DataFrame(columns=columns)

    if baseline not in {"floor", "next"}:
        raise ValueError(
            "baseline chỉ nhận 'floor' hoặc 'next'."
        )

    if W <= 0:
        raise ValueError("WINDOW_SECONDS phải lớn hơn 0.")

    prices = _filter_live_prices(prices, require_source=False)
    if prices.empty:
        return pd.DataFrame(columns=columns)

    wide = pivot_close(prices)

    if wide.empty:
        return pd.DataFrame(columns=columns)

    # Đảm bảo chỉ mục giá và thời điểm tin cùng chuẩn UTC.
    wide.index = pd.to_datetime(wide.index, utc=True)
    wide = wide.sort_index()

    d = news.copy()
    d["published_at"] = pd.to_datetime(
        d["published_at"],
        utc=True,
        errors="coerce",
    )
    d = d.dropna(subset=["published_at"])

    rows = []
    window_delta = pd.Timedelta(seconds=W)

    for r in d.itertuples():
        symbol = r.symbol

        if symbol not in wide.columns:
            continue

        published_at = r.published_at

        if baseline == "floor":
            # P0 là giá đóng cửa gần nhất không muộn hơn thời điểm tin.
            base = published_at.floor(f"{W}s")

        else:
            # P0 là cửa sổ đầy đủ đầu tiên kết thúc sau thời điểm tin.
            # Nếu tin đúng biên cửa sổ, vẫn phải chờ cửa sổ kế tiếp hoàn tất.
            base = _ceil_window(published_at, W) + window_delta

        if base not in wide.index:
            continue

        p0 = wide.at[base, symbol]

        if pd.isna(p0) or p0 <= 0:
            continue

        others = [
            col for col in wide.columns
            if col != symbol
        ]

        for k in horizons:
            if not isinstance(k, (int, np.integer)) or k <= 0:
                continue

            if baseline == "floor":
                # Mốc mục tiêu đúng k cửa sổ sau thời điểm công bố.
                # Dùng ceil để không lấy giá đóng cửa trước khi đủ k*W.
                target_time = published_at + window_delta * int(k)
                target = _ceil_window(target_time, W)
            else:
                target = base + window_delta * int(k)

            if target not in wide.index:
                continue

            pk = wide.at[target, symbol]

            if pd.isna(pk) or pk <= 0:
                continue

            ret = (pk / p0 - 1) * 100

            if others:
                base_peers = wide.loc[base, others]
                target_peers = wide.loc[target, others]

                peer_returns = (
                    target_peers / base_peers - 1
                ) * 100

                peer_ret = peer_returns.replace(
                    [np.inf, -np.inf],
                    np.nan,
                ).mean(skipna=True)
            elif len(cfg.SYMBOLS) == 1:
                # Chỉ cấu hình theo dõi một mã: không tồn tại nhóm so sánh, dùng lợi suất thô.
                peer_ret = 0.0
            else:
                # Cấu hình nhiều mã nhưng thiếu dữ liệu mã so sánh: bỏ qua để không nhầm lợi suất thô với excess.
                continue

            if pd.isna(peer_ret):
                continue

            rows.append(
                {
                    "news_id": r.news_id,
                    "symbol": symbol,
                    "published_at": published_at,
                    "label": r.label,
                    "score": r.score,
                    "k": int(k),
                    "ret": float(ret),
                    "peer_ret": float(peer_ret),
                    "excess": float(ret - peer_ret),
                }
            )

    return pd.DataFrame(rows, columns=columns)


def _clusters(g: pd.DataFrame) -> pd.DataFrame:
    """Gộp tin cùng mã, cùng cửa sổ thành một cụm quan sát.

    Các tin cùng mã và cùng cửa sổ có thể dùng chung một giá trị kết quả
    giá. Vì vậy, không nên coi từng tin trong cụm là quan sát độc lập.
    """
    pub = pd.to_datetime(g["published_at"], utc=True)

    d = g.assign(
        _window=pub.dt.floor(f"{W}s")
    )

    return (
        d.groupby(
            ["symbol", "_window"],
            as_index=False,
        )
        .agg(
            score=("score", "mean"),
            excess=("excess", "first"),
            n_news=("news_id", "count"),
        )
    )


def _sessions(g: pd.DataFrame) -> int:
    """Đếm số phiên/ngày giao dịch New York có tin."""
    pub = pd.to_datetime(g["published_at"], utc=True)

    return int(
        pub.dt.tz_convert("America/New_York")
        .dt.date.nunique()
    )


def summarize_event_study(
    ev: pd.DataFrame,
) -> pd.DataFrame:
    """Tóm tắt kết quả event study theo từng chân trời k.

    n:
        Số cặp tin - giá.

    n_clusters:
        Số cụm độc lập gần đúng theo mã x cửa sổ.

    p_perm_cluster và p_hit_cluster:
        Kiểm định tính trên các cụm, hạn chế việc đếm lặp các tin cùng
        chia sẻ một kết quả giá.

    enough_n:
        Chỉ báo dữ liệu có đạt đồng thời ngưỡng số cụm và số phiên
        theo cấu hình hay chưa.
    """
    columns = [
        "k",
        "n",
        "enough_n",
        "spearman",
        "pearson",
        "p_perm",
        "p_bonf",
        "mean_excess_pos",
        "mean_excess_neg",
        "hits",
        "n_signed",
        "hit_rate",
        "p_hit",
        "n_clusters",
        "n_sessions",
        "p_perm_cluster",
        "hits_cluster",
        "n_signed_cluster",
        "p_hit_cluster",
        "spearman_cluster",
    ]

    if ev.empty:
        return pd.DataFrame(columns=columns)

    n_tests = ev["k"].nunique()
    rows = []

    for k, g in ev.groupby("k"):
        st = correlation_stats(
            g["score"],
            g["excess"],
            groups=g["symbol"],
        )

        cl = _clusters(g)

        stc = correlation_stats(
            cl["score"],
            cl["excess"],
            groups=cl["symbol"],
        )

        sessions = _sessions(g)

        signed_cluster = cl[
            (cl["score"] != 0)
            & (cl["excess"] != 0)
        ]

        hits_cluster = int(
            (
                np.sign(signed_cluster["score"])
                == np.sign(signed_cluster["excess"])
            ).sum()
        )

        signed = g[
            (g["label"] != "neutral")
            & (g["excess"] != 0)
        ]

        hits = int(
            (
                np.sign(signed["score"])
                == np.sign(signed["excess"])
            ).sum()
        )

        p_cluster = stc["p_perm"]

        rows.append(
            {
                "k": int(k),
                "n": st["n"],
                "enough_n": (
                    len(cl) >= cfg.MIN_N_FOR_INFERENCE
                    and sessions >= cfg.MIN_SESSIONS_FOR_INFERENCE
                ),
                "spearman": st["spearman"],
                "pearson": st["pearson"],
                "p_perm": st["p_perm"],
                "p_bonf": (
                    min(1.0, p_cluster * n_tests)
                    if not math.isnan(p_cluster)
                    else float("nan")
                ),
                "mean_excess_pos": g.loc[
                    g["label"] == "positive",
                    "excess",
                ].mean(),
                "mean_excess_neg": g.loc[
                    g["label"] == "negative",
                    "excess",
                ].mean(),
                "hits": hits,
                "n_signed": len(signed),
                "hit_rate": (
                    hits / len(signed)
                    if len(signed)
                    else float("nan")
                ),
                "p_hit": binom_two_sided(
                    hits,
                    len(signed),
                ),
                "n_clusters": int(len(cl)),
                "n_sessions": sessions,
                "p_perm_cluster": p_cluster,
                "hits_cluster": hits_cluster,
                "n_signed_cluster": int(len(signed_cluster)),
                "p_hit_cluster": binom_two_sided(
                    hits_cluster,
                    len(signed_cluster),
                ),
                "spearman_cluster": stc["spearman"],
            }
        )

    return pd.DataFrame(rows, columns=columns)


def inference_limits(
    sm: pd.DataFrame,
    n_news: int,
) -> list[str]:
    """Trả về các giới hạn kiểm định kèm số liệu của lần chạy hiện tại."""
    if sm.empty:
        return ["Chưa có cặp tin–giá nào để kiểm định."]

    gate = bool(sm["enough_n"].any())

    head = (
        f"Dữ liệu: {n_news} tin → "
        f"{int(sm['n_clusters'].max())} cụm độc lập "
        f"(mã × cửa sổ), "
        f"{int(sm['n_sessions'].max())} phiên giao dịch. "
        f"Ngưỡng đánh giá: ≥ {cfg.MIN_N_FOR_INFERENCE} cụm "
        f"và ≥ {cfg.MIN_SESSIONS_FOR_INFERENCE} phiên → "
        + (
            "ĐỦ ở ít nhất một chân trời."
            if gate
            else "CHƯA ĐỦ: chỉ nên mô tả, chưa kết luận thống kê."
        )
    )

    return [
        head,
        (
            "Tin cùng mã cùng cửa sổ có thể dùng chung một giá trị kết quả; "
            "vì vậy số cụm độc lập quan trọng hơn số tin. "
            "p theo tin (p_perm, p_hit) có thể quá lạc quan."
        ),
        (
            "Các chân trời k = 1, 3, 5 có khoảng quan sát chồng lấn; "
            "các tin liên tiếp cũng có thể chồng lấn khoảng quan sát. "
            "Bonferroni chỉ hiệu chỉnh theo số chân trời, chưa hiệu chỉnh "
            "cho các phân tích khác và các mô hình khác."
        ),
        (
            "Lợi suất điều chỉnh theo nhóm dùng các mã còn lại làm tham chiếu. "
            "Nếu các mã tương quan cao, kết quả không độc lập chéo; "
            "hoán vị trong từng mã không loại bỏ hoàn toàn phụ thuộc theo thời điểm."
        ),
        (
            "Số phiên ít khiến biến động chung của thị trường trong một vài "
            "phiên có thể chi phối kết quả; không nên suy rộng sang thời kỳ khác."
        ),
        (
            "Sức mạnh kiểm định thấp khi mẫu nhỏ. Không có ý nghĩa thống kê "
            "không đồng nghĩa với việc không tồn tại mối liên hệ. "
            "Kết quả chỉ mô tả mối liên hệ, không chứng minh quan hệ nhân quả "
            "hoặc khả năng dự báo."
        ),
    ]


# ---------------------------------------------------------------------------
# 2. Cảm xúc tích lũy và biến động giá cửa sổ kế tiếp
# ---------------------------------------------------------------------------

def state_panel(
    news: pd.DataFrame,
    prices: pd.DataFrame,
    half_life_min: float = 30.0,
    horizon: int = 1,
) -> pd.DataFrame:
    """Tạo bảng mã x timestamp để phân tích cảm xúc tích lũy.

    sentiment:
        Chỉ số cảm xúc tích lũy tại timestamp, chỉ dùng tin đã xuất hiện
        trước hoặc tại timestamp.

    fwd_excess:
        Phần trăm thay đổi giá điều chỉnh theo nhóm so sánh trong horizon
        cửa sổ kế tiếp. Đây là biến kết quả để phân tích mối liên hệ,
        không phải dự báo giá.
    """
    columns = [
        "symbol",
        "timestamp",
        "sentiment",
        "fwd_excess",
    ]

    if prices.empty:
        return pd.DataFrame(columns=columns)

    if horizon <= 0:
        raise ValueError("horizon phải lớn hơn 0.")

    prices = _filter_live_prices(prices, require_source=False)
    if prices.empty:
        return pd.DataFrame(columns=columns)

    wide = pivot_close(prices)

    if wide.empty:
        return pd.DataFrame(columns=columns)

    wide.index = pd.to_datetime(wide.index, utc=True)
    wide = wide.sort_index()

    fwd = (wide.shift(-horizon) / wide - 1) * 100

    out = []

    for sym in wide.columns:
        peer_prices = fwd.drop(columns=[sym])

        if peer_prices.empty:
            # Không có mã so sánh: không thể tính excess theo nhóm.
            continue

        peer_returns = peer_prices.mean(axis=1)

        sentiment = decayed_sentiment(
            news,
            sym,
            wide.index,
            half_life_min,
        )

        out.append(
            pd.DataFrame(
                {
                    "symbol": sym,
                    "timestamp": wide.index,
                    "sentiment": sentiment,
                    "fwd_excess": (
                        fwd[sym] - peer_returns
                    ).to_numpy(),
                }
            )
        )

    if not out:
        return pd.DataFrame(columns=columns)

    return (
        pd.concat(out, ignore_index=True)
        .replace([np.inf, -np.inf], np.nan)
        .dropna(subset=["fwd_excess"])
        .reset_index(drop=True)
    )


def state_analysis(
    news: pd.DataFrame,
    prices: pd.DataFrame,
    half_life_min: float = 30.0,
    horizon: int = 1,
) -> tuple[dict, pd.DataFrame]:
    """Phân tích tương quan giữa cảm xúc tích lũy và biến động giá kế tiếp."""
    panel = state_panel(
        news,
        prices,
        half_life_min,
        horizon,
    )

    if panel.empty:
        return {"n": 0}, panel

    d = panel.copy()

    # Khử trung bình theo từng mã để giảm ảnh hưởng khác biệt cố định
    # giữa các mã cổ phiếu.
    for column in ("sentiment", "fwd_excess"):
        d[column] = (
            d[column]
            - d.groupby("symbol")[column].transform("mean")
        )

    stats = correlation_stats(
        d["sentiment"],
        d["fwd_excess"],
        groups=d["symbol"],
    )

    return stats, panel


# ---------------------------------------------------------------------------
# Tóm tắt theo mã cổ phiếu
# ---------------------------------------------------------------------------

def symbol_summary(
    news: pd.DataFrame,
    prices: pd.DataFrame,
    symbols: list[str] | None = None,
) -> pd.DataFrame:
    """Tổng hợp số tin, cảm xúc và biến động giá theo từng mã đang theo dõi."""
    rows = []

    prices = _filter_live_prices(prices, require_source=False)
    wide = (
        pivot_close(prices)
        if not prices.empty
        else pd.DataFrame()
    )

    # Tính biến động từ cửa sổ hợp lệ đầu tiên đến cuối cùng của TỪNG mã,
    # tránh mất toàn bộ dữ liệu khi các mã không khớp giao dịch đúng cùng 1 phút biên trên IEX.
    raw_returns: dict[str, float] = {}
    if not wide.empty:
        for col in wide.columns:
            s = wide[col].dropna()
            s = s[s > 0]
            if len(s) >= 2:
                raw_returns[col] = float((s.iloc[-1] / s.iloc[0] - 1) * 100)
    total_return = pd.Series(raw_returns, dtype=float)

    for sym in (symbols if symbols is not None else cfg.SYMBOLS):
        symbol_news = news[
            news["symbol"] == sym
        ]

        raw_return = float(
            total_return.get(sym, float("nan"))
        )

        peer_returns = total_return.drop(
            sym,
            errors="ignore",
        )

        peer_return = (
            float(peer_returns.mean())
            if len(peer_returns)
            else float("nan")
        )

        adjusted_return = (
            raw_return - peer_return
            if not math.isnan(raw_return)
            and not math.isnan(peer_return)
            else float("nan")
        )

        rows.append(
            {
                "symbol": sym,
                "so_tin": len(symbol_news),
                "diem_tb": (
                    symbol_news["score"].mean()
                    if len(symbol_news)
                    else float("nan")
                ),
                "ty_le_tich_cuc": (
                    (symbol_news["label"] == "positive").mean()
                    if len(symbol_news)
                    else float("nan")
                ),
                "ty_le_tieu_cuc": (
                    (symbol_news["label"] == "negative").mean()
                    if len(symbol_news)
                    else float("nan")
                ),
                "doi_gia_%": raw_return,
                "doi_gia_dieu_chinh_nhom_%": adjusted_return,
            }
        )

    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------
# 3. Phân tích theo ngày
# ---------------------------------------------------------------------------

def daily_analysis(
    news: pd.DataFrame,
    daily: pd.DataFrame,
) -> tuple[pd.DataFrame, dict]:
    """Đối chiếu cảm xúc tin tức với biến động giá theo ngày.

    Mỗi tin được gán vào ngày phản ứng R: phiên đầu tiên đóng cửa sau
    thời điểm đăng tin. Tin đăng sau giờ đóng cửa hoặc vào cuối tuần/ngày
    nghỉ sẽ được gán sang phiên tiếp theo có trong dữ liệu giá.

    ex_same:
        Biến động điều chỉnh theo nhóm của ngày R. Chỉ tiêu này có thể
        bao gồm biến động xảy ra trước thời điểm tin được công bố.

    ex_next:
        Biến động điều chỉnh theo nhóm của ngày R+1. Đây là khoảng thời
        gian sau ngày phản ứng R, nhưng vẫn không đủ để khẳng định nhân quả.
    """
    if news.empty or daily.empty:
        return pd.DataFrame(), {}

    d = daily.copy()

    d["date"] = pd.to_datetime(
        d["date"],
        errors="coerce",
    )

    d = d.dropna(subset=["date"])

    close = (
        d.pivot(
            index="date",
            columns="symbol",
            values="close",
        )
        .sort_index()
    )

    if close.empty:
        return pd.DataFrame(), {}

    returns = close.pct_change() * 100

    excess = pd.DataFrame(
        {
            symbol: (
                returns[symbol]
                - returns.drop(columns=[symbol]).mean(axis=1)
            )
            for symbol in returns.columns
        },
        index=returns.index,
    )

    published = pd.to_datetime(
        news["published_at"],
        utc=True,
        errors="coerce",
    )

    # Chuyển giờ công bố sang New York. Cộng 8 giờ rồi chuẩn hóa
    # để xác định ngày lịch chứa mốc đóng cửa 16:00 ET.
    published_et = published.dt.tz_convert(
        "America/New_York"
    )

    asof = (
        published_et + pd.Timedelta(hours=8)
    ).dt.tz_localize(None).dt.normalize()

    dates = excess.index
    positions = dates.searchsorted(asof.to_numpy())

    n2 = news.copy()
    n2["pos"] = positions
    n2 = n2[n2["pos"] < len(dates)].copy()

    if n2.empty:
        return pd.DataFrame(), {}

    n2["R"] = dates[
        n2["pos"].to_numpy()
    ]

    agg = (
        n2.groupby(
            ["symbol", "R", "pos"]
        )
        .agg(
            sentiment=("score", "mean"),
            n_news=("score", "size"),
        )
        .reset_index()
    )

    agg["ex_same"] = [
        (
            excess.at[row.R, row.symbol]
            if row.symbol in excess.columns
            else np.nan
        )
        for row in agg.itertuples()
    ]

    agg["ex_next"] = [
        (
            excess.iloc[row.pos + 1][row.symbol]
            if (
                row.pos + 1 < len(dates)
                and row.symbol in excess.columns
            )
            else np.nan
        )
        for row in agg.itertuples()
    ]

    stats = {
        "same_day": correlation_stats(
            agg["sentiment"],
            agg["ex_same"],
            groups=agg["symbol"],
        ),
        "next_day": correlation_stats(
            agg["sentiment"],
            agg["ex_next"],
            groups=agg["symbol"],
        ),
    }

    return (
        agg.drop(columns="pos"),
        stats,
    )