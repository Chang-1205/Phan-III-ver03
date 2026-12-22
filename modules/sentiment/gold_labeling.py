"""Hỗ trợ tạo tập nhãn tay `gold_labeled.csv` từ tin thật: gán nhãn, gộp hai người gán, độ đồng thuận (Cohen's kappa).

Quy trình (chi tiết: docs/HUONG_DAN_GAN_NHAN.md):
  1. `python -m modules.sentiment.evaluate --export-sample 150` -> data/news/gold_to_label.csv (hoặc nút tạo mẫu trên trang "Gán nhãn tin")
  2. Mỗi người mở trang "Gán nhãn tin" trong dashboard, nhập tên rồi gán nhãn -> data/news/gold_labels_<tên>.csv
     (trang KHÔNG hiển thị điểm của mô hình để tránh gán nhãn thiên lệch)
  3. python -m modules.sentiment.gold_labeling merge data/news/gold_labels_a.csv data/news/gold_labels_b.csv
       -> in tỷ lệ đồng thuận, kappa; ghi gold_disagreements.csv nếu có bất đồng
  4. Hai người thống nhất các mục bất đồng, điền cột final_label, rồi chạy lại lệnh trên thêm --resolved data/news/gold_disagreements.csv
       -> ghi gold_labeled.csv khi đã giải quyết hết
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

import pandas as pd

from modules.sentiment import config as cfg

LABELS = ["positive", "negative", "neutral"]
SKIP = "skip"                          # không đánh giá được: loại khỏi tập vàng và khỏi tính kappa
ANNOTATION_LABELS = LABELS + [SKIP]
ID_COLUMNS = ["news_id", "symbol"]

# Quy tắc gán nhãn: nhãn đo CẢM XÚC CỦA VĂN BẢN, không phải tác động đã xảy ra lên giá. Hai khái niệm khác nhau:
#   - cảm xúc văn bản: nhà đầu tư đọc RIÊNG nội dung tin thấy điều gì có lợi/bất lợi cho công ty được nêu tên
#     (đúng quy ước Financial PhraseBank dùng để huấn luyện FinBERT); đây là thứ FinBERT/từ điển ước lượng.
#   - tác động lên giá: giá thực tế biến động ra sao sau tin; đó là biến KẾT QUẢ của nghiên cứu sự kiện (mục 4.4).
# Nếu gán nhãn theo giá (hoặc sau khi nhìn giá), phép đánh giá mô hình và phép kiểm định tin–giá trở thành vòng luẩn quẩn.
RULES_MD = """**Quy tắc gán nhãn (đọc kỹ trước khi gán)**

1. Nhãn là **cảm xúc của chính văn bản** đối với **công ty được nêu tên**, như một nhà đầu tư đọc riêng nội dung tin tại thời điểm đăng:
   tin cho thấy điều có lợi (tích cực), bất lợi (tiêu cực) hay không đổi triển vọng của công ty (trung tính).
2. **Không** nhìn biểu đồ giá, **không** dùng điều bạn biết về giá sau đó, **không** gán theo việc giá thực tế tăng hay giảm.
   Tin tốt mà giá vẫn giảm vẫn là *tích cực*; đó là việc của kiểm định tin–giá, không phải của nhãn.
3. Chỉ dựa vào chữ trong tiêu đề và tóm tắt. Tin vừa tốt vừa xấu thì gán theo **ý chính về công ty**; thật sự cân bằng thì *trung tính*.
4. Chọn **Không đánh giá được** khi: tin không thật sự nói về công ty này (chỉ được gắn mã), tin chỉ thuật lại biến động giá
   ("cổ phiếu giảm 2%") vì nhãn sẽ trùng với biến kết quả, hoặc tiêu đề/tóm tắt không đủ thông tin.

Ví dụ: "Nvidia reports record quarterly revenue" → tích cực (kể cả khi giá sau đó giảm). "Tesla recalls 100,000 vehicles" → tiêu cực.
"Microsoft to hold annual shareholder meeting on Dec 10" → trung tính. "Amazon shares fall 2% in early trading" → không đánh giá được."""


def slug(name: str) -> str:
    s = re.sub(r"[^0-9a-zA-Z_-]+", "_", name.strip().lower()).strip("_")
    return s[:40]


def labels_path(annotator: str) -> Path:
    return cfg.NEWS_DIR / f"gold_labels_{slug(annotator)}.csv"


def load_sample(path: Path | None = None) -> pd.DataFrame:
    p = path or cfg.GOLD_TO_LABEL_CSV
    df = pd.read_csv(p, encoding="utf-8-sig")
    df["summary"] = df.get("summary", "").fillna("") if "summary" in df else ""
    return df


def load_labels(annotator: str) -> dict[tuple[str, str], str]:
    p = labels_path(annotator)
    if not p.exists():
        return {}
    df = pd.read_csv(p, encoding="utf-8-sig")
    return {(str(r.news_id), str(r.symbol)): r.human_label for r in df.itertuples() if r.human_label in ANNOTATION_LABELS}


def save_label(annotator: str, sample: pd.DataFrame, news_id: str, symbol: str, label: str) -> None:
    """Ghi (hoặc sửa) nhãn một mục vào file riêng của người gán; ghi lại cả file nên sửa nhãn cũ được."""
    if label not in ANNOTATION_LABELS:
        raise ValueError(f"Nhãn phải thuộc {ANNOTATION_LABELS}")
    current = load_labels(annotator)
    current[(str(news_id), str(symbol))] = label
    rows = []
    for r in sample.itertuples():
        key = (str(r.news_id), str(r.symbol))
        if key in current:
            rows.append({"news_id": r.news_id, "symbol": r.symbol, "headline": r.headline, "summary": r.summary,
                         "human_label": current[key]})
    p = labels_path(annotator)
    p.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_csv(p, index=False, encoding="utf-8-sig")


def cohen_kappa(a: list[str], b: list[str]) -> float:
    """Hệ số Cohen's kappa cho hai người gán trên cùng các mục (nhãn rời rạc). NaN nếu không xác định được."""
    n = len(a)
    if n == 0 or n != len(b):
        return float("nan")
    observed = sum(x == y for x, y in zip(a, b)) / n
    expected = sum((a.count(c) / n) * (b.count(c) / n) for c in set(a) | set(b))
    return float("nan") if expected == 1 else (observed - expected) / (1 - expected)


def merge(path_a: Path, path_b: Path) -> tuple[pd.DataFrame, dict]:
    """Gộp nhãn của hai người trên các mục CẢ HAI đã gán. Trả về (bảng gộp, thống kê)."""
    a = pd.read_csv(path_a, encoding="utf-8-sig").rename(columns={"human_label": "label_a"})
    b = pd.read_csv(path_b, encoding="utf-8-sig")[[*ID_COLUMNS, "human_label"]].rename(columns={"human_label": "label_b"})
    m = a.merge(b, on=ID_COLUMNS, how="inner")
    both_total = len(m)
    m = m[(m["label_a"] != SKIP) & (m["label_b"] != SKIP)].reset_index(drop=True)    # "không đánh giá được" bị loại
    m["agree"] = m["label_a"] == m["label_b"]
    stats = {"items_a": len(a), "items_b": len(b), "items_both_raw": both_total, "skipped_by_either": both_total - len(m),
             "items_both": len(m), "agreement": float(m["agree"].mean()) if len(m) else float("nan"),
             "kappa": cohen_kappa(list(m["label_a"]), list(m["label_b"])), "disagreements": int((~m["agree"]).sum())}
    return m, stats


def finalize(merged: pd.DataFrame, resolved: pd.DataFrame | None) -> tuple[pd.DataFrame | None, list[str]]:
    """Tạo bảng gold cuối. Mục đồng thuận lấy nhãn chung; mục bất đồng phải có final_label hợp lệ trong `resolved`.
    Trả về (bảng gold hoặc None nếu còn mục chưa giải quyết, danh sách vấn đề)."""
    problems: list[str] = []
    final = merged.copy()
    final["human_label"] = final["label_a"].where(final["agree"])
    if resolved is not None and "final_label" in resolved:
        fix = {(str(r.news_id), str(r.symbol)): str(r.final_label).strip().lower() for r in resolved.itertuples()
               if str(r.final_label).strip().lower() in LABELS}
        for i, r in final[~final["agree"]].iterrows():
            final.loc[i, "human_label"] = fix.get((str(r.news_id), str(r.symbol)))
    pending = final[final["human_label"].isna()]
    if len(pending):
        problems.append(f"Còn {len(pending)} mục bất đồng chưa có final_label hợp lệ (positive/negative/neutral)")
        return None, problems
    return final[["news_id", "symbol", "headline", "summary", "human_label"]], problems


def write_meta(gold_path: Path, gold: pd.DataFrame, stats: dict, label_files: list[str]) -> Path:
    """Ghi gold_labeled.meta.json: số mẫu, phân bố nhãn, đồng thuận, kappa, số mục bị loại; làm bằng chứng bàn giao."""
    import json
    from datetime import datetime, timezone

    meta = {"created_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "n": int(len(gold)),
            "label_counts": {k: int(v) for k, v in gold["human_label"].value_counts().items()},
            "initial_agreement": stats["agreement"], "cohen_kappa": stats["kappa"],
            "skipped_by_either": stats["skipped_by_either"], "annotator_files": [Path(p).name for p in label_files],
            "rule": "cảm xúc của văn bản, không phải tác động lên giá (xem RULES_MD)"}
    out = gold_path.with_suffix(".meta.json")
    out.write_text(json.dumps(meta, ensure_ascii=False, indent=2, allow_nan=True), encoding="utf-8")
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    m = sub.add_parser("merge", help="Gộp nhãn của hai người gán")
    m.add_argument("labels_a")
    m.add_argument("labels_b")
    m.add_argument("--resolved", help="gold_disagreements.csv đã điền cột final_label")
    args = ap.parse_args()
    merged, st = merge(Path(args.labels_a), Path(args.labels_b))
    print(f"Mục cả hai đã gán: {st['items_both_raw']} (A: {st['items_a']}, B: {st['items_b']}); loại {st['skipped_by_either']} mục "
          f"\"không đánh giá được\"; còn {st['items_both']}; đồng thuận ban đầu "
          f"{st['agreement'] * 100:.1f}%; Cohen's kappa = {st['kappa']:.3f}; bất đồng: {st['disagreements']}")
    resolved = pd.read_csv(args.resolved, encoding="utf-8-sig") if args.resolved else None
    gold, problems = finalize(merged, resolved)
    if gold is None:
        out = cfg.NEWS_DIR / "gold_disagreements.csv"
        dis = merged[~merged["agree"]][["news_id", "symbol", "headline", "summary", "label_a", "label_b"]].copy()
        dis["final_label"] = ""
        dis.to_csv(out, index=False, encoding="utf-8-sig")
        print("; ".join(problems) + f". Đã ghi {out}: điền cột final_label rồi chạy lại với --resolved.")
        return 1
    if len(gold) < 100:
        print(f"CẢNH BÁO: chỉ có {len(gold)} mục (< 100); độ chính xác/F1 chỉ mang tính tham khảo.")
    gold.to_csv(cfg.GOLD_LABELED_CSV, index=False, encoding="utf-8-sig")
    write_meta(cfg.GOLD_LABELED_CSV, gold, st, [args.labels_a, args.labels_b])
    print(f"Đã ghi {cfg.GOLD_LABELED_CSV} ({len(gold)} mục). Chạy: python -m modules.sentiment.evaluate --gold {cfg.GOLD_LABELED_CSV}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
