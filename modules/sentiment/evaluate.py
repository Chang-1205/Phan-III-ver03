"""Đánh giá Phần III.B cho mục 4.6: chất lượng mô hình cảm xúc và mối liên hệ tin tức - giá.

  python -m modules.sentiment.evaluate                      # báo cáo tổng hợp -> data/news/evaluation_report.md
  python -m modules.sentiment.evaluate --export-sample 100  # xuất 100 tin ngẫu nhiên để nhóm gán nhãn tay
  python -m modules.sentiment.evaluate --gold data/news/gold_labeled.csv   # đo độ chính xác trên bộ nhãn tay

Bộ nhãn tay (cột human_label: positive/negative/neutral) là cách đúng để đo độ chính xác trên chính tin của dự án.
data/news/gold_mini.csv chỉ là bộ kiểm tra nhanh (smoke test) gồm câu do nhóm tự viết, KHÔNG phải thước đo chuẩn.
"""
from __future__ import annotations

import logging

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

from modules.sentiment import config as cfg
from modules.sentiment import price_link as pl
from modules.sentiment import storage
from modules.sentiment.preprocess import build_model_text
from modules.sentiment.sentiment import LexiconAnalyzer, detect_language, get_analyzer, supports_language

LABELS = list(cfg.LABELS)


log = logging.getLogger("evaluate")

def classification_report(y_true: list[str], y_pred: list[str]) -> dict:
    cm = pd.crosstab(pd.Series(y_true, name="that"), pd.Series(y_pred, name="du_doan")).reindex(
        index=LABELS, columns=LABELS, fill_value=0)
    f1s = {}
    for lab in LABELS:
        tp = cm.at[lab, lab]
        prec = tp / cm[lab].sum() if cm[lab].sum() else 0.0
        rec = tp / cm.loc[lab].sum() if cm.loc[lab].sum() else 0.0
        f1s[lab] = 2 * prec * rec / (prec + rec) if prec + rec else 0.0
    n = int(cm.to_numpy().sum())
    return {"n": n, "accuracy": float(np.trace(cm.to_numpy()) / n) if n else float("nan"),
            "macro_f1": float(np.mean(list(f1s.values()))), "f1": f1s, "confusion": cm}


def evaluate_gold(path: Path, analyzers: list) -> dict[str, dict]:
    df = pd.read_csv(path).dropna(subset=["human_label"])
    df["human_label"] = df["human_label"].str.strip().str.lower()
    df = df[df["human_label"].isin(LABELS)]
    texts = [build_model_text(h, s if isinstance(s, str) else "") for h, s in zip(df["headline"], df.get("summary", [""] * len(df)))]
    return {a.name: classification_report(df["human_label"].tolist(), [r["label"] for r in a.analyze(texts)]) for a in analyzers}


def export_sample(n: int, seed: int = 1) -> int:
    df = storage.load()
    df = df[df["provider"] != "demo"] if "provider" in df else df
    df = df.drop_duplicates("news_id")
    if df.empty:
        raise SystemExit("Chưa có tin thật trong cơ sở dữ liệu. Hãy chạy run_batch hoặc news_collector trước.")
    s = df.sample(min(n, len(df)), random_state=seed)[["news_id", "symbol", "headline", "summary"]].copy()
    s["human_label"] = ""
    s.to_csv(cfg.GOLD_TO_LABEL_CSV, index=False, encoding="utf-8-sig")
    return len(s)


def model_coverage(news: pd.DataFrame) -> dict:
    """Kiểm tra FinBERT và Lexicon có nhận CÙNG tập tin hay không (P1).

    So sánh tập khóa (news_id, symbol) của từng mô hình. Phần chỉ có ở một mô hình được giải thích bằng
    phạm vi ngôn ngữ (FinBERT chỉ chấm tiếng Anh) hoặc bằng việc worker chưa đọc hết news.raw.
    """
    out: dict = {"models": {}, "common": 0, "only": {}, "explained_by_language": {}}
    if news.empty or "model" not in news:
        return out
    keysets = {m: set(zip(g["news_id"], g["symbol"])) for m, g in news.groupby("model")}
    out["models"] = {m: len(k) for m, k in keysets.items()}
    if len(keysets) < 2:
        return out
    common = set.intersection(*keysets.values())
    out["common"] = len(common)
    lang_by_key = {}
    if "language" in news:
        for nid, sym, lang in zip(news["news_id"], news["symbol"], news["language"]):
            if isinstance(lang, str):
                lang_by_key[(nid, sym)] = lang
    for m, keys in keysets.items():
        extra = keys - common
        out["only"][m] = len(extra)
    # phần chỉ có ở Lexicon mà FinBERT không chấm: bao nhiêu do ngoài phạm vi ngôn ngữ
    if "finbert" in keysets and "lexicon" in keysets:
        extra = keysets["lexicon"] - keysets["finbert"]
        out["explained_by_language"]["lexicon_only"] = sum(
            1 for k in extra if lang_by_key.get(k) not in (None, "en"))
    return out


def evaluate_gold_common(path: Path, analyzers: list) -> tuple[dict[str, dict], dict]:
    """So sánh các mô hình trên CÙNG tập mẫu nhãn tay, chỉ gồm mẫu mà MỌI mô hình đều hỗ trợ ngôn ngữ.

    Cách này tránh so sánh không công bằng (FinBERT bị chấm cả câu tiếng Việt mà nó không được huấn luyện).
    Trả về (kết quả từng mô hình, thông tin phạm vi: n tổng, n dùng, n bị loại theo ngôn ngữ).
    """
    df = pd.read_csv(path).dropna(subset=["human_label"])
    df["human_label"] = df["human_label"].str.strip().str.lower()
    df = df[df["human_label"].isin(LABELS)].reset_index(drop=True)
    summaries = df["summary"] if "summary" in df else pd.Series([""] * len(df))
    texts = [build_model_text(h, x if isinstance(x, str) else "") for h, x in zip(df["headline"], summaries)]
    langs = [detect_language(t) for t in texts]
    keep = [i for i, lang in enumerate(langs) if all(supports_language(a, lang) for a in analyzers)]
    info = {"n_total": len(df), "n_common": len(keep), "n_excluded_language": len(df) - len(keep)}
    counts = df["human_label"].value_counts().to_dict()
    if len(df) < 100 or min((counts.get(l, 0) for l in LABELS), default=0) < 10:
        log.warning("Bộ nhãn tay nhỏ hoặc lệch (n=%d, phân bố %s): accuracy/F1 chỉ mang tính tham khảo; cần >=100 mẫu và >=10 mẫu mỗi nhãn", len(df), counts)
    y_true = [df["human_label"].iloc[i] for i in keep]
    sub_texts = [texts[i] for i in keep]
    reports = {a.name: classification_report(y_true, [r["label"] for r in a.analyze(sub_texts)]) for a in analyzers}
    return reports, info


def source_quality_report(news: pd.DataFrame, symbols: list[str] | None = None) -> pd.DataFrame:
    """Phân biệt CHẤT LƯỢNG và ĐỘ BAO PHỦ của từng nguồn tin (P1).

    Độ bao phủ: số bài khác nhau, số mã được phủ / tổng số mã, số bài trung bình mỗi mã, khoảng thời gian.
    Chất lượng: tỷ lệ bản ghi mà tiêu đề nhắc trực tiếp công ty (relevance=headline) so với chỉ được gắn mã (tag),
    tỷ lệ thiếu tóm tắt, tỷ lệ tin tiếng Anh (phù hợp FinBERT). Nguồn phủ rộng chưa chắc chất lượng cao.
    """
    symbols = symbols or list(cfg.SYMBOLS)
    cols = ["source", "bai_khac_nhau", "ma_duoc_phu", "do_phu_ma_%", "bai_tb_moi_ma", "ty_le_headline_%",
            "ty_le_chi_tag_%", "ty_le_thieu_tom_tat_%", "ty_le_tieng_anh_%", "tu", "den"]
    if news.empty:
        return pd.DataFrame(columns=cols)
    base = news.drop_duplicates(["news_id", "symbol"])
    rows = []
    for prov, g in base.groupby("provider"):
        covered = sorted(set(g["symbol"]) & set(symbols))
        n_articles = g["news_id"].nunique()
        rel = g["relevance"].value_counts(normalize=True) if "relevance" in g else pd.Series(dtype=float)
        no_summary = (g["summary"].fillna("").str.strip() == "").mean() if "summary" in g else float("nan")
        en = (g["language"] == "en").mean() if "language" in g and g["language"].notna().any() else float("nan")
        rows.append({
            "source": prov, "bai_khac_nhau": int(n_articles), "ma_duoc_phu": len(covered),
            "do_phu_ma_%": 100 * len(covered) / len(symbols) if symbols else float("nan"),
            "bai_tb_moi_ma": len(g) / max(len(covered), 1),
            "ty_le_headline_%": 100 * float(rel.get("headline", 0.0)),
            "ty_le_chi_tag_%": 100 * float(rel.get("tag", 0.0)),
            "ty_le_thieu_tom_tat_%": 100 * float(no_summary),
            "ty_le_tieng_anh_%": 100 * float(en),
            "tu": g["published_at"].min(), "den": g["published_at"].max(),
        })
    return pd.DataFrame(rows, columns=cols)



def _fmt(x, d=3):
    return "-" if x is None or (isinstance(x, float) and np.isnan(x)) else f"{x:.{d}f}"


def build_report(model: str | None = None) -> str:
    news = storage.load(model=model) if model else storage.load()
    all_models_news = news
    prices = pl.load_prices()
    L = ["# Báo cáo đánh giá Phần III.B", ""]
    if news.empty:
        return "\n".join(L + ["Chưa có tin tức trong cơ sở dữ liệu."])
    if model is None and news["model"].nunique() > 1:
        model = "finbert" if "finbert" in set(news["model"]) else news["model"].iloc[0]
        news = news[news["model"] == model]
    elif model is None:
        model = news["model"].iloc[0]
    real = news[news["provider"] != "demo"]
    demo = (news["provider"] == "demo").all()
    L += [f"- Mô hình: **{model}**" + ("  \n- ⚠️ **Toàn bộ tin là dữ liệu minh hoạ (demo), kết quả bên dưới KHÔNG dùng để kết luận.**" if demo else ""), ""]

    L += ["## 1. Dữ liệu tin tức",
          f"- Số bản ghi (tin x mã): {len(news)}; số bài báo khác nhau: {news['news_id'].nunique()}",
          f"- Khoảng thời gian: {news['published_at'].min():%Y-%m-%d %H:%M} đến {news['published_at'].max():%Y-%m-%d %H:%M} UTC",
          f"- Nguồn: {', '.join(sorted(news['provider'].unique()))}", "",
          "| Mã | Số tin | Tích cực | Trung tính | Tiêu cực | Điểm TB |", "|---|---|---|---|---|---|"]
    for sym in cfg.SYMBOLS:
        n = news[news["symbol"] == sym]
        c = n["label"].value_counts()
        L.append(f"| {sym} | {len(n)} | {c.get('positive', 0)} | {c.get('neutral', 0)} | {c.get('negative', 0)} | {_fmt(n['score'].mean(), 2)} |")

    real = news[news["provider"] != "demo"]
    if not real.empty and real["scored_at"].notna().any():
        lat = (pd.to_datetime(real["scored_at"], utc=True) - real["published_at"]).dt.total_seconds() / 60
        L += ["", f"- Độ trễ từ lúc tin đăng đến lúc chấm điểm xong (phút): trung vị {lat.median():.1f}, P95 {lat.quantile(0.95):.1f} "
                  "(chỉ có ý nghĩa khi collector chạy liên tục; chạy bù tin lịch sử sẽ cho số lớn)"]
    cov = model_coverage(all_models_news)
    if len(cov.get("models", {})) > 1:
        only = ", ".join(f"{m}: {n}" for m, n in cov["only"].items())
        L += ["", "### Kiểm tra các mô hình nhận cùng tập tin",
              f"- Số cặp (bài × mã) mỗi mô hình: {cov['models']}; chung cho mọi mô hình: {cov['common']}",
              f"- Chỉ có ở một mô hình: {only}; trong phần chỉ có ở Lexicon, {cov['explained_by_language'].get('lexicon_only', 0)} "
              "bản ghi do ngoài phạm vi tiếng Anh của FinBERT (phần còn lại: worker chưa đọc hết `news.raw`)."]
    sq = source_quality_report(real)
    if not sq.empty:
        L += ["", "### Chất lượng và độ bao phủ theo nguồn tin", "",
              "| Nguồn | Bài khác nhau | Mã được phủ | Độ phủ mã (%) | Bài TB/mã | Headline nhắc công ty (%) | Chỉ được gắn mã (%) | Thiếu tóm tắt (%) | Tiếng Anh (%) |",
              "|---|---|---|---|---|---|---|---|---|"]
        for r in sq.itertuples(index=False):
            L.append(f"| {r[0]} | {r[1]} | {r[2]} | {_fmt(r[3], 0)} | {_fmt(r[4], 1)} | {_fmt(r[5], 0)} | {_fmt(r[6], 0)} | {_fmt(r[7], 0)} | {_fmt(r[8], 0)} |")
        L += ["", "Độ bao phủ cho biết nguồn có đủ tin cho mọi mã hay không; chất lượng cho biết tin có thực sự nói về mã được gắn."]
    L += ["", "## 2. Tin và giá (nghiên cứu sự kiện)",
          "> Điểm cảm xúc ở đây là cảm xúc của văn bản. Quan hệ yếu giữa điểm và giá KHÔNG chứng minh mô hình phân loại kém: "
          "độ chính xác của mô hình chỉ đo trên nhãn tay theo cảm xúc văn bản (mục 5), còn tin–giá trả lời câu hỏi khác "
          "(tin có dự báo giá hay không)."]
    ev = pl.event_study(news, prices)
    if ev.empty:
        L.append("Không có tin nào nằm trong vùng giá của III.A (cần chạy đồng thời hai phần, xem README).")
    else:
        sm = pl.summarize_event_study(ev)
        L += [f"| k (cửa sổ {cfg.WINDOW_SECONDS}s) | n tin | n cụm độc lập | Spearman | p hoán vị (theo tin) | p hoán vị (theo cụm) | p hiệu chỉnh Bonferroni (theo cụm) | TB điều chỉnh theo nhóm khi tin + (%) | TB điều chỉnh theo nhóm khi tin − (%) | Đúng hướng (theo cụm) | p nhị thức (theo cụm) | Đủ điều kiện kết luận |",
              "|---|---|---|---|---|---|---|---|---|---|---|---|"]
        for r in sm.itertuples():
            L.append(f"| {r.k} | {r.n} | {r.n_clusters} | {_fmt(r.spearman)} | {_fmt(r.p_perm)} | {_fmt(r.p_perm_cluster)} | {_fmt(r.p_bonf)} | {_fmt(r.mean_excess_pos, 4)} | {_fmt(r.mean_excess_neg, 4)} | {r.hits_cluster}/{r.n_signed_cluster} | {_fmt(r.p_hit_cluster)} | {'có' if r.enough_n else 'KHÔNG (mô tả)'} |")
        L += ["", "**Giới hạn của kiểm định (đọc trước khi diễn giải):**"] + [f"- {x}" for x in pl.inference_limits(sm, int(ev["news_id"].nunique()))]
        ev2 = pl.event_study(news, prices, baseline="next")
        if not ev2.empty:
            sm2 = pl.summarize_event_study(ev2)
            L += ["", "Kiểm tra độ nhạy (mốc cơ sở = cửa sổ kế tiếp, không gồm giá trước tin): " + "; ".join(
                f"k={r.k}: n={r.n}, Spearman={_fmt(r.spearman)}, p={_fmt(r.p_perm)}" for r in sm2.itertuples())]
    st, _ = pl.state_analysis(news, prices)
    L += ["", "## 3. Chỉ số cảm xúc tích luỹ và giá cửa sổ kế tiếp",
          f"- n = {st.get('n', 0)} cặp (mã x cửa sổ); Spearman = {_fmt(st.get('spearman'))}; Pearson = {_fmt(st.get('pearson'))}; p hoán vị = {_fmt(st.get('p_perm'))}"]
    if cfg.DAILY_BARS_CSV.exists():
        agg, ds = pl.daily_analysis(news, pd.read_csv(cfg.DAILY_BARS_CSV))
        L += ["", "## 4. Phân tích theo ngày"]
        for k, name in (("same_day", "cùng ngày"), ("next_day", "ngày kế tiếp")):
            v = ds.get(k, {})
            L.append(f"- {name}: n = {v.get('n', 0)}, Spearman = {_fmt(v.get('spearman'))}, p hoán vị = {_fmt(v.get('p_perm'))}")

    gold = cfg.GOLD_LABELED_CSV if cfg.GOLD_LABELED_CSV.exists() else cfg.GOLD_MINI_CSV
    if gold.exists():
        L += ["", f"## 5. Độ chính xác mô hình trên `{gold.name}`" + ("" if gold == cfg.GOLD_LABELED_CSV else " (chỉ là smoke test)")]
        analyzers = [LexiconAnalyzer()]
        try:
            fb = get_analyzer("finbert")
            analyzers.append(fb)
        except Exception:
            L.append("(FinBERT chưa cài nên chỉ đo bộ từ điển)")
        reps, info = evaluate_gold_common(gold, analyzers)
        L.append(f"Cùng một tập mẫu cho mọi mô hình: {info['n_common']}/{info['n_total']} mẫu "
                 f"(loại {info['n_excluded_language']} mẫu ngoài phạm vi ngôn ngữ của FinBERT).")
        for name, rep in reps.items():
            L.append(f"- **{name}**: n = {rep['n']}, accuracy = {_fmt(rep['accuracy'], 2)}, macro-F1 = {_fmt(rep['macro_f1'], 2)}")
    return "\n".join(L)


def source_log_summary() -> pd.DataFrame:
    """Tổng hợp source_log.jsonl: mỗi nguồn được gọi bao nhiêu lần, thành công/thất bại, mã lỗi."""
    import json
    if not cfg.SOURCE_LOG.exists():
        return pd.DataFrame(columns=["source", "calls", "ok", "failed", "statuses"])
    rows = [json.loads(l) for l in cfg.SOURCE_LOG.read_text(encoding="utf-8").splitlines() if l.strip()]
    df = pd.DataFrame(rows)
    out = []
    for src, g in df.groupby("source"):
        bad = g[~g["ok"]]["status"].astype(str).value_counts().to_dict()
        out.append({"source": src, "calls": len(g), "ok": int(g["ok"].sum()), "failed": int((~g["ok"]).sum()),
                    "statuses": ", ".join(f"{k} x{v}" for k, v in bad.items()) or "-"})
    return pd.DataFrame(out)


def time_analyzer(analyzer, texts: list[str], repeat: int = 3) -> float:
    """Thời gian trung bình (ms) để chấm một lô `texts`."""
    import time
    analyzer.analyze(texts[:2])  # khởi động
    t0 = time.perf_counter()
    for _ in range(repeat):
        analyzer.analyze(texts)
    return (time.perf_counter() - t0) / repeat * 1000


def report_tables() -> str:
    """Các bảng số liệu THẬT, đúng khuôn Bảng 4.1 đến 4.4 của báo cáo, để chép thẳng vào Word."""
    news_all = storage.load()
    real = news_all[news_all["provider"] != "demo"] if not news_all.empty else news_all
    if real.empty:
        raise SystemExit("Chưa có tin THẬT (provider khác demo). Chạy collector/run_batch trước; "
                         "không dùng tin demo để lập bảng cho báo cáo.")
    prices = pl.load_prices()
    L = ["# Số liệu cho báo cáo III.B (chỉ gồm tin thật)", ""]
    # Bảng 4.1
    L += ["## Bảng 4.1. Nguồn tin thực sự chạy", "",
          "| Nguồn | Số lần gọi | Thành công | Thất bại (mã lỗi) | Số bài báo khác nhau thu được |", "|---|---|---|---|---|"]
    sl = source_log_summary()
    uniq = real.drop_duplicates("news_id").groupby("provider").size().to_dict()
    for src in sorted(set(sl["source"]) | set(uniq)):
        r = sl[sl["source"] == src]
        calls, ok, bad, st = (int(r["calls"].iloc[0]), int(r["ok"].iloc[0]), int(r["failed"].iloc[0]), r["statuses"].iloc[0]) if len(r) else ("-", "-", "-", "-")
        L.append(f"| {src} | {calls} | {ok} | {bad} ({st}) | {uniq.get(src, 0)} |")
    # chọn mô hình
    model = "finbert" if "finbert" in set(real["model"]) else real["model"].iloc[0]
    news = real[real["model"] == model]
    L += ["", f"Mô hình dùng cho Bảng 4.2 và 4.4: **{model}**; khoảng thời gian tin: {news['published_at'].min():%Y-%m-%d %H:%M} đến {news['published_at'].max():%Y-%m-%d %H:%M} UTC; "
          f"vùng giá III.A: {prices['timestamp'].min():%H:%M} đến {prices['timestamp'].max():%H:%M} UTC ({prices['timestamp'].nunique()} cửa sổ)." if not prices.empty else "",
          "", "## Bảng 4.2. Số tin và phân bố cảm xúc theo mã", "",
          "| Mã | Số tin | Tích cực | Trung tính | Tiêu cực | Điểm TB | Số tin nằm trong vùng giá III.A |", "|---|---|---|---|---|---|---|"]
    lo, hi = (prices["timestamp"].min(), prices["timestamp"].max()) if not prices.empty else (None, None)
    for sym in cfg.SYMBOLS:
        n = news[news["symbol"] == sym]
        c = n["label"].value_counts()
        inside = int(((n["published_at"] >= lo) & (n["published_at"] <= hi)).sum()) if lo is not None else 0
        L.append(f"| {sym} | {len(n)} | {c.get('positive', 0)} | {c.get('neutral', 0)} | {c.get('negative', 0)} | {_fmt(n['score'].mean(), 2)} | {inside} |")
    # Bảng 4.3
    L += ["", "## Bảng 4.3. So sánh mô hình trên bộ gán nhãn tay", ""]
    if cfg.GOLD_LABELED_CSV.exists():
        analyzers = [LexiconAnalyzer()]
        try:
            analyzers.append(get_analyzer("finbert"))
        except Exception as exc:
            L.append(f"(FinBERT chưa chạy được: {exc})")
        reps, info = evaluate_gold_common(cfg.GOLD_LABELED_CSV, analyzers)
        L.append(f"Mọi mô hình được chấm trên CÙNG {info['n_common']}/{info['n_total']} mẫu nhãn tay "
                 f"(loại {info['n_excluded_language']} mẫu ngoài phạm vi ngôn ngữ của mô hình hẹp nhất).")
        sample = [build_model_text(h, "") for h in pd.read_csv(cfg.GOLD_LABELED_CSV)["headline"].head(16)]
        L += ["| Mô hình | n | Accuracy | Macro-F1 | Thời gian chấm 16 tin (ms) |", "|---|---|---|---|---|"]
        for a in analyzers:
            rep = reps[a.name]
            L.append(f"| {a.name} | {rep['n']} | {_fmt(rep['accuracy'], 2)} | {_fmt(rep['macro_f1'], 2)} | {time_analyzer(a, sample):.0f} |")
    else:
        L.append("Chưa có `data/news/gold_labeled.csv`. Chạy `--export-sample 100`, gán nhãn tay rồi lưu lại.")
    # Bảng 4.4
    L += ["", "## Bảng 4.4. Cảm xúc tin và lợi suất điều chỉnh theo nhóm cổ phiếu so sánh sau k phút", ""]
    ev = pl.event_study(news, prices)
    if ev.empty:
        L.append("Không có tin nào nằm trong vùng giá III.A: cần chạy collector đồng thời với pipeline III.A.")
    else:
        sm = pl.summarize_event_study(ev)
        L += [f"| k (cửa sổ {cfg.WINDOW_SECONDS}s) | n tin | n cụm | Spearman | p hoán vị (cụm) | p hiệu chỉnh (cụm) | TB điều chỉnh theo nhóm khi tin + (%) | TB điều chỉnh theo nhóm khi tin − (%) | Đúng hướng (cụm) | Đủ điều kiện kết luận? |",
              "|---|---|---|---|---|---|---|---|---|---|"]
        for r in sm.itertuples():
            L.append(f"| {r.k} | {r.n} | {r.n_clusters} | {_fmt(r.spearman)} | {_fmt(r.p_perm_cluster)} | {_fmt(r.p_bonf)} | {_fmt(r.mean_excess_pos, 4)} | {_fmt(r.mean_excess_neg, 4)} | {r.hits_cluster}/{r.n_signed_cluster} | {'có' if r.enough_n else 'không'} |")
        L += ["", "Giới hạn: " + " ".join(pl.inference_limits(sm, int(ev["news_id"].nunique())))]
    st, _ = pl.state_analysis(news, prices)
    L += ["", f"Chỉ số cảm xúc tích luỹ (T = 30 phút): n = {st.get('n', 0)} cặp, Spearman = {_fmt(st.get('spearman'))}, p hoán vị = {_fmt(st.get('p_perm'))}."]
    return "\n".join(L)


def main() -> None:
    ap = argparse.ArgumentParser(description="Evaluate III.B sentiment analysis")
    ap.add_argument("--model", choices=["finbert", "lexicon"])
    ap.add_argument("--export-sample", type=int, metavar="N")
    ap.add_argument("--bang-bao-cao", action="store_true", help="Export real-data report tables")
    ap.add_argument("--gold", type=Path)
    args = ap.parse_args()
    if args.bang_bao_cao:
        text = report_tables()
        out = cfg.NEWS_DIR / "bang_so_lieu_bao_cao.md"
        out.write_text(text, encoding="utf-8")
        print(text)
        print(f"\nĐã lưu {out}")
        return
    if args.export_sample:
        n = export_sample(args.export_sample)
        print(f"Đã xuất {n} tin vào {cfg.GOLD_TO_LABEL_CSV}. Điền cột human_label rồi lưu thành {cfg.GOLD_LABELED_CSV.name}")
        return
    if args.gold:
        analyzers = [LexiconAnalyzer()]
        try:
            analyzers.append(get_analyzer("finbert"))
        except Exception as exc:
            print("Bỏ qua FinBERT:", exc)
        reps, info = evaluate_gold_common(args.gold, analyzers)
        print(f"Tập mẫu chung: {info['n_common']}/{info['n_total']} (loại {info['n_excluded_language']} mẫu ngoài phạm vi ngôn ngữ)")
        for name, rep in reps.items():
            print(f"\n== {name} ==  n={rep['n']}  accuracy={rep['accuracy']:.3f}  macro-F1={rep['macro_f1']:.3f}")
            print(rep["confusion"])
        return
    text = build_report(args.model)
    cfg.EVAL_REPORT.write_text(text, encoding="utf-8")
    print(text)
    print(f"\nĐã lưu {cfg.EVAL_REPORT}")


if __name__ == "__main__":
    main()
