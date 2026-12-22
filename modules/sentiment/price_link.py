"""Kết hợp cảm xúc tin tức với biến động giá (mục 4.5 và 4.6).

Đầu vào chính là bảng SQLite agg_prices của III.A; CSV chuẩn hoá chỉ là fallback
để tích hợp với máy khác hoặc dữ liệu đã xuất.

Ba cách nhìn, từ cụ thể đến tổng quát:
  1. Nghiên cứu sự kiện (event study): với mỗi tin, đo mức thay đổi giá của mã đó trong k cửa sổ kế tiếp,
     trừ đi mức thay đổi trung bình của nhóm cổ phiếu so sánh (các mã còn lại trong danh sách, 4 mã khi
     chạy đúng 5 mã). Đây là lợi suất điều chỉnh theo nhóm so sánh, KHÔNG phải lợi suất vượt thị trường:
     nhóm 4 mã công nghệ vốn tương quan cao nên chỉ loại được phần biến động chung của chính nhóm đó.
  2. Chỉ số cảm xúc tích luỹ (phân rã theo thời gian): tổng điểm các tin gần đây, tin càng cũ càng giảm trọng số.
     Dùng chỉ số này tại cuối mỗi cửa sổ để dự báo mức thay đổi giá của cửa sổ kế tiếp.
  3. Phân tích theo ngày (cần giá ngày, xem price_history.py): cho phép có nhiều mẫu hơn.

Mọi kiểm định dùng hoán vị ngẫu nhiên (permutation test) nên không cần scipy. Đây là phân tích THĂM DÒ:
với dữ liệu ngắn, kết quả chỉ mang tính minh hoạ phương pháp, không dùng để kết luận quan hệ nhân quả.
"""
from __future__ import annotations

import logging
import sqlite3
import math
from pathlib import Path

import numpy as np
import pandas as pd

from modules.sentiment import config as cfg

W = cfg.WINDOW_SECONDS
log = logging.getLogger("price_link")


# ------------------------------------------------------------------ đọc giá
def load_prices(path: Path | None = None) -> pd.DataFrame:
    if path is None and cfg.PRICES_DB.exists():
        with sqlite3.connect(cfg.PRICES_DB, timeout=5) as con:
            table = con.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='agg_prices'"
            ).fetchone()
            if table:
                try:
                    df = pd.read_sql_query(
                        "SELECT symbol, timestamp, price, volume, data_source, run_id, trade_count "
                        "FROM agg_prices",
                        con,
                    )
                except pd.errors.DatabaseError as exc:
                    raise ValueError(f"Không đọc được bảng SQLite giá: {exc}") from exc
                return _normalize_prices(df, cfg.PRICES_DB)
    p = path or cfg.PRICES_CSV
    if not Path(p).exists():
        return pd.DataFrame(columns=["symbol", "timestamp", "price", "volume"])
    try:
        df = pd.read_csv(p)
    except (pd.errors.ParserError, pd.errors.EmptyDataError) as exc:
        raise ValueError(f"Không đọc được schema CSV giá tại {p}: {exc}") from exc
    required = {"symbol", "timestamp", "price", "volume"}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"Dữ liệu giá thiếu cột bắt buộc tại {p}: {', '.join(sorted(missing))}")
    return _normalize_prices(df, p)


def _normalize_prices(df: pd.DataFrame, source: Path) -> pd.DataFrame:
    required = {"symbol", "timestamp", "price", "volume"}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"Dữ liệu giá thiếu cột bắt buộc tại {source}: {', '.join(sorted(missing))}")
    df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
    invalid_timestamps = int(df["timestamp"].isna().sum())
    if invalid_timestamps:
        log.warning("Bỏ qua %d dòng giá có timestamp không hợp lệ trong %s", invalid_timestamps, source)
    df = df.dropna(subset=["timestamp"]).drop_duplicates(["symbol", "timestamp"])
    return df.sort_values(["timestamp", "symbol"]).reset_index(drop=True)


def pivot_close(prices: pd.DataFrame) -> pd.DataFrame:
    return prices.pivot(index="timestamp", columns="symbol", values="price").sort_index()


# ----------------------------------------------------------- thống kê nhỏ
def _rank_corr(x: np.ndarray, y: np.ndarray) -> float:
    if len(x) < 3:
        return float("nan")
    rx, ry = pd.Series(x).rank().to_numpy(), pd.Series(y).rank().to_numpy()
    if rx.std() == 0 or ry.std() == 0:
        return float("nan")
    return float(np.corrcoef(rx, ry)[0, 1])


def _pearson(x: np.ndarray, y: np.ndarray) -> float:
    if len(x) < 3 or np.std(x) == 0 or np.std(y) == 0:
        return float("nan")
    return float(np.corrcoef(x, y)[0, 1])


def correlation_stats(x, y, groups=None, n_perm: int = 5000, seed: int = 7) -> dict:
    """Pearson, Spearman và p-value hoán vị hai phía cho Spearman (hoán vị y trong từng nhóm nếu có `groups`)."""
    x, y = np.asarray(x, float), np.asarray(y, float)
    ok = ~(np.isnan(x) | np.isnan(y))
    x, y = x[ok], y[ok]
    g = np.asarray(groups)[ok] if groups is not None else np.zeros(len(x), dtype=int)
    out = {"n": int(len(x)), "pearson": _pearson(x, y), "spearman": _rank_corr(x, y), "p_perm": float("nan")}
    if len(x) < 5 or math.isnan(out["spearman"]):
        return out
    rng = np.random.default_rng(seed)
    idx = [np.where(g == k)[0] for k in np.unique(g)]
    count = 0
    for _ in range(n_perm):
        yp = y.copy()
        for ii in idx:
            yp[ii] = y[rng.permutation(ii)]
        r = _rank_corr(x, yp)
        if not math.isnan(r) and abs(r) >= abs(out["spearman"]) - 1e-12:
            count += 1
    out["p_perm"] = (count + 1) / (n_perm + 1)
    return out


def binom_two_sided(k: int, n: int) -> float:
    """p-value nhị thức chính xác, hai phía, giả thuyết p = 0.5."""
    if n == 0:
        return float("nan")
    tail = sum(math.comb(n, i) for i in range(max(k, n - k), n + 1)) / 2 ** n
    return min(1.0, 2 * tail)


# ------------------------------------------------- cảm xúc theo cửa sổ thời gian
def bucket_sentiment(news: pd.DataFrame, window_seconds: int = W) -> pd.DataFrame:
    """Điểm cảm xúc trung bình mỗi (mã, cửa sổ); nhãn thời gian khớp timestamp III.A."""
    if news.empty:
        return pd.DataFrame(columns=["symbol", "timestamp", "mean_score", "n_news", "n_pos", "n_neg"])
    d = news.copy()
    d["timestamp"] = d["published_at"].dt.floor(f"{window_seconds}s") + pd.Timedelta(seconds=window_seconds)
    g = d.groupby(["symbol", "timestamp"])
    return g.agg(mean_score=("score", "mean"), n_news=("score", "size"),
                 n_pos=("label", lambda s: int((s == "positive").sum())),
                 n_neg=("label", lambda s: int((s == "negative").sum()))).reset_index()


def decayed_sentiment(news: pd.DataFrame, symbol: str, times, half_life_min: float = 30.0) -> np.ndarray:
    """Chỉ số cảm xúc tích luỹ tại các thời điểm `times`: tổng điểm tin (đã đăng trước thời điểm đó)
    nhân 0.5^(tuổi tin / chu kỳ bán rã). Không dùng tin tương lai nên không rò rỉ thông tin."""
    times = pd.DatetimeIndex(times)
    sub = news[news["symbol"] == symbol]
    if sub.empty or len(times) == 0:
        return np.zeros(len(times))
    return _decay_matrix(sub["published_at"], sub["score"].to_numpy(float), times, half_life_min)


def _decay_matrix(pub: pd.Series, scores: np.ndarray, times: pd.DatetimeIndex, half_life_min: float) -> np.ndarray:
    pub_s = (pub - pd.Timestamp("1970-01-01", tz="UTC")).dt.total_seconds().to_numpy()
    ev_s = np.asarray((times - pd.Timestamp("1970-01-01", tz="UTC")).total_seconds())
    age_min = (ev_s[:, None] - pub_s[None, :]) / 60.0
    w = np.where(age_min >= 0, 0.5 ** (np.clip(age_min, 0, None) / half_life_min), 0.0)
    return w @ scores


# ----------------------------------------------------------- 1. event study
def event_study(news: pd.DataFrame, prices: pd.DataFrame, horizons=(1, 3, 5), baseline: str = "floor") -> pd.DataFrame:
    """Mỗi dòng: một tin x một chân trời k (số cửa sổ).

    Quy tắc thời gian (tin đăng lúc t, W = WINDOW_SECONDS):
      baseline="floor" (mặc định): P0 = giá cuối cửa sổ kết thúc tại floor_W(t) <= t.
      baseline="next": P0 = giá cuối cửa sổ kế tiếp, sau khi tin được đăng.
    Pk = giá cuối cửa sổ thứ k sau mốc cơ sở; thời lượng = k * W giây.
    excess = % đổi giá P0 -> Pk trừ trung bình của nhóm cổ phiếu so sánh (lợi suất điều chỉnh theo nhóm,
    `peer_ret` = trung bình lợi suất của các mã còn lại cùng khoảng P0 -> Pk).

    Không dùng dữ liệu tương lai: cả P0 lẫn giá của nhóm so sánh đều lấy ở mốc <= thời điểm tin (baseline="floor")
    hoặc > thời điểm tin (baseline="next"); chỉ Pk (sau tin) đóng vai trò biến kết quả."""
    cols = ["news_id", "symbol", "published_at", "label", "score", "k", "ret", "peer_ret", "excess"]
    if news.empty or prices.empty:
        return pd.DataFrame(columns=cols)
    wide = pivot_close(prices)
    rows = []
    for r in news.itertuples():
        if r.symbol not in wide.columns:
            continue
        base = r.published_at.floor(f"{W}s") + (pd.Timedelta(seconds=W) if baseline == "next" else pd.Timedelta(0))
        if base not in wide.index:
            continue
        others = [c for c in wide.columns if c != r.symbol]
        p0 = wide.at[base, r.symbol]
        for k in horizons:
            tk = base + pd.Timedelta(seconds=W * k)
            if tk not in wide.index or pd.isna(p0) or pd.isna(wide.at[tk, r.symbol]):
                continue
            ret = (wide.at[tk, r.symbol] / p0 - 1) * 100
            mkt = ((wide.loc[tk, others] / wide.loc[base, others] - 1) * 100).mean(skipna=True)
            if not others and len(cfg.SYMBOLS) == 1:  # chỉ theo dõi 1 mã: không có nhóm so sánh, dùng lợi suất thô
                mkt = 0.0
            if pd.isna(mkt):
                continue
            rows.append({"news_id": r.news_id, "symbol": r.symbol, "published_at": r.published_at,
                         "label": r.label, "score": r.score, "k": k, "ret": ret,
                         "peer_ret": mkt, "excess": ret - mkt})
    return pd.DataFrame(rows, columns=cols)


def _clusters(g: pd.DataFrame) -> pd.DataFrame:
    """Gộp các tin cùng mã, cùng cửa sổ: chúng dùng chung MỘT giá trị kết quả (cùng P0 và Pk) nên chỉ là một quan sát độc lập.

    Trả về mỗi cụm một dòng: score = trung bình điểm các tin trong cụm, excess = giá trị kết quả chung, n_news = số tin."""
    pub = pd.to_datetime(g["published_at"])
    pub = pub.dt.tz_localize("UTC") if pub.dt.tz is None else pub
    d = g.assign(_window=pub.dt.floor(f"{W}s"))
    return d.groupby(["symbol", "_window"], as_index=False).agg(score=("score", "mean"), excess=("excess", "first"), n_news=("news_id", "count"))


def _sessions(g: pd.DataFrame) -> int:
    """Số phiên giao dịch khác nhau (ngày lịch theo giờ New York) có tin."""
    pub = pd.to_datetime(g["published_at"])
    pub = pub.dt.tz_localize("UTC") if pub.dt.tz is None else pub
    return int(pub.dt.tz_convert("America/New_York").dt.date.nunique())


def summarize_event_study(ev: pd.DataFrame) -> pd.DataFrame:
    """Tóm tắt theo chân trời k. `n` là số tin; kết luận thống kê dựa trên CỤM độc lập (mã x cửa sổ), không dựa trên số tin.

    p_perm / p_hit tính trên từng tin (giả định các tin độc lập, thường quá lạc quan); p_perm_cluster / p_hit_cluster tính trên cụm.
    p_bonf và enough_n dùng bản theo cụm: enough_n yêu cầu đủ số cụm (>= MIN_N_FOR_INFERENCE) VÀ đủ số phiên (>= MIN_SESSIONS_FOR_INFERENCE)."""
    cols = ["k", "n", "enough_n", "spearman", "pearson", "p_perm", "p_bonf", "mean_excess_pos", "mean_excess_neg", "hits", "n_signed", "hit_rate", "p_hit",
            "n_clusters", "n_sessions", "p_perm_cluster", "hits_cluster", "n_signed_cluster", "p_hit_cluster", "spearman_cluster"]
    rows = []
    n_tests = ev["k"].nunique()  # số chân trời đã thử: hiệu chỉnh Bonferroni để tránh "thử nhiều, chọn cái đẹp"
    for k, g in ev.groupby("k"):
        st = correlation_stats(g["score"], g["excess"], groups=g["symbol"])
        cl = _clusters(g)
        stc = correlation_stats(cl["score"], cl["excess"], groups=cl["symbol"])
        sessions = _sessions(g)
        signed_c = cl[(cl["score"] != 0) & (cl["excess"] != 0)]
        hits_c = int((np.sign(signed_c["score"]) == np.sign(signed_c["excess"])).sum())
        signed = g[(g["label"] != "neutral") & (g["excess"] != 0)]
        hits = int((np.sign(signed["score"]) == np.sign(signed["excess"])).sum())
        p_c = stc["p_perm"]
        rows.append({"spearman_cluster": stc["spearman"], "k": int(k), "n": st["n"], "n_clusters": int(len(cl)), "n_sessions": sessions, "p_perm_cluster": p_c,
                     "hits_cluster": hits_c, "n_signed_cluster": int(len(signed_c)), "p_hit_cluster": binom_two_sided(hits_c, len(signed_c)),
                     "enough_n": len(cl) >= cfg.MIN_N_FOR_INFERENCE and sessions >= cfg.MIN_SESSIONS_FOR_INFERENCE,
                     "spearman": st["spearman"], "pearson": st["pearson"],
                     "p_perm": st["p_perm"], "p_bonf": min(1.0, p_c * n_tests) if not math.isnan(p_c) else float("nan"),
                     "mean_excess_pos": g.loc[g["label"] == "positive", "excess"].mean(),
                     "mean_excess_neg": g.loc[g["label"] == "negative", "excess"].mean(),
                     "hits": hits, "n_signed": len(signed),
                     "hit_rate": hits / len(signed) if len(signed) else float("nan"),
                     "p_hit": binom_two_sided(hits, len(signed))})
    return pd.DataFrame(rows, columns=cols)


def inference_limits(sm: pd.DataFrame, n_news: int) -> list[str]:
    """Các giới hạn của kiểm định tin–giá, kèm CON SỐ cụ thể của lần chạy này (dùng cho báo cáo và dashboard)."""
    if sm.empty:
        return ["Chưa có cặp tin–giá nào để kiểm định."]
    r = sm.iloc[0]
    gate = bool(sm["enough_n"].any())
    head = (f"Dữ liệu: {n_news} tin → {int(sm['n_clusters'].max())} cụm độc lập (mã × cửa sổ), {int(sm['n_sessions'].max())} phiên giao dịch. "
            f"Ngưỡng kết luận: ≥ {cfg.MIN_N_FOR_INFERENCE} cụm và ≥ {cfg.MIN_SESSIONS_FOR_INFERENCE} phiên → "
            + ("ĐỦ ở ít nhất một chân trời." if gate else "CHƯA ĐỦ: chỉ là mô tả, không kết luận thống kê."))
    return [head,
            "Tin cùng mã cùng cửa sổ dùng chung một giá trị kết quả nên số quan sát độc lập là số cụm, không phải số tin; p theo tin (`p_perm`, `p_hit`) thường quá lạc quan.",
            "Các chân trời k = 1, 3, 5 chồng lấn nhau và các tin liên tiếp chồng lấn khoảng quan sát, nên các phép thử không độc lập; Bonferroni chỉ hiệu chỉnh theo số chân trời, "
            "chưa hiệu chỉnh cho các phân tích khác (trạng thái tích luỹ, theo ngày) và hai mô hình.",
            "Lợi suất điều chỉnh theo nhóm lấy các mã còn lại làm tham chiếu và 5 mã tương quan cao, nên kết quả của các mã không độc lập chéo; hoán vị trong từng mã không phá được phụ thuộc theo thời điểm.",
            "Số phiên ít thì biến động chung của thị trường trong vài phiên chi phối kết quả; không suy rộng sang thời kỳ khác.",
            "Sức mạnh kiểm định thấp khi mẫu nhỏ: không có ý nghĩa thống kê không có nghĩa là không có tác động. Kết quả chỉ mô tả mối quan hệ, không chứng minh quan hệ nhân quả."]


# ------------------------------------------- 2. cảm xúc tích luỹ -> giá cửa sổ kế
def state_panel(news: pd.DataFrame, prices: pd.DataFrame, half_life_min: float = 30.0, horizon: int = 1) -> pd.DataFrame:
    """Bảng (mã x cuối cửa sổ): x = chỉ số cảm xúc tích luỹ tại thời điểm đó,
    y = % đổi giá điều chỉnh theo nhóm so sánh trong `horizon` cửa sổ kế tiếp."""
    cols = ["symbol", "timestamp", "sentiment", "fwd_excess"]
    if prices.empty:
        return pd.DataFrame(columns=cols)
    wide = pivot_close(prices)
    fwd = (wide.shift(-horizon) / wide - 1) * 100
    out = []
    for sym in wide.columns:
        others = fwd.drop(columns=[sym]).mean(axis=1)
        x = decayed_sentiment(news, sym, wide.index, half_life_min)
        out.append(pd.DataFrame({"symbol": sym, "timestamp": wide.index, "sentiment": x,
                                 "fwd_excess": (fwd[sym] - others).to_numpy()}))
    return pd.concat(out).dropna(subset=["fwd_excess"]).reset_index(drop=True)


def state_analysis(news: pd.DataFrame, prices: pd.DataFrame, half_life_min: float = 30.0, horizon: int = 1) -> tuple[dict, pd.DataFrame]:
    panel = state_panel(news, prices, half_life_min, horizon)
    if panel.empty:
        return {"n": 0}, panel
    d = panel.copy()
    for c in ("sentiment", "fwd_excess"):  # khử trung bình theo từng mã (loại khác biệt cố định giữa các mã)
        d[c] = d[c] - d.groupby("symbol")[c].transform("mean")
    return correlation_stats(d["sentiment"], d["fwd_excess"], groups=d["symbol"]), panel


# ------------------------------------------------------------ tóm tắt theo mã
def symbol_summary(news: pd.DataFrame, prices: pd.DataFrame) -> pd.DataFrame:
    rows = []
    wide = pivot_close(prices) if not prices.empty else pd.DataFrame()
    tot = (wide.iloc[-1] / wide.iloc[0] - 1) * 100 if len(wide) >= 2 else pd.Series(dtype=float)
    for sym in cfg.SYMBOLS:
        n = news[news["symbol"] == sym]
        rows.append({
            "symbol": sym, "so_tin": len(n),
            "diem_tb": n["score"].mean() if len(n) else float("nan"),
            "ty_le_tich_cuc": (n["label"] == "positive").mean() if len(n) else float("nan"),
            "ty_le_tieu_cuc": (n["label"] == "negative").mean() if len(n) else float("nan"),
            "doi_gia_%": float(tot.get(sym, float("nan"))),
            "doi_gia_dieu_chinh_nhom_%": float(tot.get(sym, float("nan")) - tot.drop(sym, errors="ignore").mean()) if len(tot) else float("nan"),
        })
    return pd.DataFrame(rows)


# ------------------------------------------------------- 3. phân tích theo ngày
def daily_analysis(news: pd.DataFrame, daily: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    """Mỗi tin được gán vào 'ngày phản ứng' R: phiên đầu tiên đóng cửa sau thời điểm đăng tin
    (tin sau 16:00 giờ New York hoặc cuối tuần/lễ chuyển sang phiên kế tiếp).
    ex_same = đổi giá điều chỉnh theo nhóm so sánh của ngày R (có thể gồm phần trước khi tin ra); ex_next = của ngày R+1 (không rò rỉ)."""
    if news.empty or daily.empty:
        return pd.DataFrame(), {}
    d = daily.copy()
    d["date"] = pd.to_datetime(d["date"])
    close = d.pivot(index="date", columns="symbol", values="close").sort_index()
    ret = close.pct_change() * 100
    exc = pd.DataFrame({s: ret[s] - ret.drop(columns=[s]).mean(axis=1) for s in ret.columns})
    et = news["published_at"].dt.tz_convert("America/New_York")
    asof = (et + pd.Timedelta(hours=8)).dt.tz_localize(None).dt.normalize()  # 16:00 ET + 8h = nửa đêm
    dates = exc.index
    pos = dates.searchsorted(asof.to_numpy())
    n2 = news.assign(pos=pos)
    n2 = n2[n2["pos"] < len(dates)]
    n2["R"] = dates[n2["pos"].to_numpy()]
    agg = n2.groupby(["symbol", "R", "pos"]).agg(sentiment=("score", "mean"), n_news=("score", "size")).reset_index()
    agg["ex_same"] = [exc.at[r.R, r.symbol] if r.symbol in exc.columns else np.nan for r in agg.itertuples()]
    agg["ex_next"] = [exc.iloc[r.pos + 1][r.symbol] if (r.pos + 1 < len(dates) and r.symbol in exc.columns) else np.nan
                      for r in agg.itertuples()]
    stats = {"same_day": correlation_stats(agg["sentiment"], agg["ex_same"], groups=agg["symbol"]),
             "next_day": correlation_stats(agg["sentiment"], agg["ex_next"], groups=agg["symbol"])}
    return agg.drop(columns="pos"), stats
