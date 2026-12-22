"""Phân tích cảm xúc tin tức tài chính (mục 4.4).

Hai bộ phân tích dùng chung một giao diện `analyze(texts) -> list[dict]`:
  - FinBertAnalyzer : mô hình ProsusAI/finbert (BERT huấn luyện thêm trên văn bản tài chính, 3 nhãn).
  - LexiconAnalyzer : từ điển từ khóa tài chính tự xây + xử lý phủ định. Nhẹ, chạy tức thì, dùng làm
                      phương án dự phòng và mốc so sánh (baseline) với FinBERT.

Kết quả mỗi văn bản: {label, p_neg, p_neu, p_pos, score, model}
  score = p_pos - p_neg, nằm trong [-1, 1] (dương = tích cực).
"""
from __future__ import annotations

import logging
import math
import re
import unicodedata

from modules.sentiment import config as cfg

log = logging.getLogger("sentiment")


def _result(p_neg: float, p_neu: float, p_pos: float, model: str) -> dict:
    probs = {"negative": p_neg, "neutral": p_neu, "positive": p_pos}
    label = max(probs, key=probs.get)
    return {"label": label, "p_neg": round(p_neg, 4), "p_neu": round(p_neu, 4), "p_pos": round(p_pos, 4),
            "score": round(p_pos - p_neg, 4), "model": model}


# ============================================================ FinBERT
class FinBertAnalyzer:
    # ProsusAI/finbert được huấn luyện trên văn bản tài chính TIẾNG ANH: không đưa tiếng Việt/ngôn ngữ khác vào.
    supported_languages = frozenset({"en"})

    def __init__(self, model_name: str | None = None, batch_size: int = 16, pipe=None):
        self.name = "finbert"
        self.batch_size = batch_size
        if pipe is None:
            from transformers import pipeline  # import chậm, chỉ khi thật sự dùng FinBERT
            pipe = pipeline("text-classification", model=model_name or cfg.FINBERT_NAME,
                            top_k=None, truncation=True, max_length=256)
        self.pipe = pipe

    def analyze(self, texts: list[str]) -> list[dict]:
        if not texts:
            return []
        outputs = self.pipe(list(texts), batch_size=self.batch_size)
        results = []
        for out in outputs:
            p = {d["label"].lower(): float(d["score"]) for d in out}
            results.append(_result(p.get("negative", 0.0), p.get("neutral", 0.0), p.get("positive", 0.0), self.name))
        return results


# ============================================================ Lexicon
# Từ điển do nhóm tự soạn theo ngữ cảnh tin tài chính (trọng số 1 = nhẹ, 2 = mạnh), có tham khảo ý tưởng
# của Loughran và McDonald (2011): từ trung tính ở đời thường (liability, cost, tax) không tính là tiêu cực.
POS = {
    "beat": 1.5, "beats": 1.5, "surge": 2, "surges": 2, "surged": 2, "soar": 2, "soars": 2, "soared": 2,
    "rally": 1.5, "rallies": 1.5, "rallied": 1.5, "jump": 1.5, "jumps": 1.5, "jumped": 1.5,
    "gain": 1, "gains": 1, "gained": 1, "rise": 1, "rises": 1, "rose": 1, "climb": 1, "climbs": 1,
    "record": 1.5, "strong": 1, "stronger": 1, "growth": 1, "grow": 1, "grows": 1, "boost": 1.5,
    "boosts": 1.5, "upgrade": 2, "upgraded": 2, "upgrades": 2, "outperform": 2, "outperforms": 2,
    "bullish": 2, "optimistic": 1.5, "profit": 1, "profits": 1, "profitable": 1.5, "raises": 1,
    "raised": 1, "approval": 1.5, "approved": 1.5, "wins": 1.5, "win": 1, "won": 1, "partnership": 1,
    "expands": 1, "expansion": 1, "exceeds": 1.5, "exceeded": 1.5, "tops": 1.5, "topped": 1.5,
    "rebound": 1.5, "rebounds": 1.5, "recovery": 1, "breakthrough": 2, "buyback": 1, "dividend": 0.5,
    "momentum": 1, "demand": 0.5, "innovative": 1, "milestone": 1, "robust": 1.5, "accelerates": 1.5,
    "soaring": 2, "booming": 2, "thrive": 1.5, "lead": 0.5, "leads": 0.5, "confidence": 1,
}
NEG = {
    "miss": 1.5, "misses": 1.5, "missed": 1.5, "plunge": 2, "plunges": 2, "plunged": 2, "tumble": 2,
    "tumbles": 2, "tumbled": 2, "slump": 2, "slumps": 2, "fall": 1, "falls": 1, "fell": 1, "drop": 1,
    "drops": 1, "dropped": 1, "decline": 1, "declines": 1, "declined": 1, "sink": 1.5, "sinks": 1.5,
    "lawsuit": 1.5, "sued": 1.5, "sues": 1.5, "probe": 1.5, "investigation": 1.5, "investigate": 1.5,
    "downgrade": 2, "downgraded": 2, "downgrades": 2, "underperform": 2, "cut": 1, "cuts": 1,
    "layoffs": 2, "layoff": 2, "recall": 1.5, "recalls": 1.5, "fraud": 2.5, "weak": 1, "weaker": 1,
    "weakness": 1, "loss": 1, "losses": 1, "warning": 1.5, "warns": 1.5, "warned": 1.5, "bearish": 2,
    "concern": 1, "concerns": 1, "fears": 1.5, "fear": 1.5, "slows": 1, "slowdown": 1.5, "delay": 1,
    "delays": 1, "delayed": 1, "fine": 1, "fined": 1.5, "ban": 1.5, "banned": 1.5, "tariff": 1,
    "tariffs": 1, "shortage": 1.5, "selloff": 2, "sell-off": 2, "crash": 2.5, "crashes": 2.5,
    "antitrust": 1.5, "risk": 0.5, "risks": 0.5, "struggle": 1.5, "struggles": 1.5, "disappoint": 1.5,
    "disappoints": 1.5, "disappointing": 1.5, "halt": 1.5, "halts": 1.5, "slashes": 1.5, "slashed": 1.5,
    "bankruptcy": 2.5, "default": 2, "breach": 1.5, "hack": 1.5, "outage": 1.5, "pressure": 1,
    "headwinds": 1.5, "worries": 1.5, "worry": 1.5, "plummet": 2, "plummets": 2, "lowers": 1, "lowered": 1,
}
PHRASES = {  # cụm từ (xét trước từ đơn), giá trị cộng/trừ trực tiếp
    "all-time high": 2, "record high": 2, "beats estimates": 2, "tops estimates": 2, "above expectations": 1.5,
    "price target raised": 2, "raises price target": 2, "raises guidance": 2, "strong demand": 1.5,
    "misses estimates": -2, "below expectations": -1.5, "price target cut": -2, "cuts price target": -2,
    "lowers guidance": -2, "cuts guidance": -2, "job cuts": -2, "short seller": -1.5, "sell rating": -1.5,
}
NEGATORS = {"not", "no", "never", "without", "n't", "neither", "nor", "fails", "failed", "unable"}
_TOK = re.compile(r"[a-z]+(?:[-'][a-z]+)*|\d+(?:\.\d+)?%?")
_VI_HINTS = {
    "co phieu", "tin tuc", "loi nhuan", "doanh thu", "tich cuc", "tieu cuc",
    "thua lo", "ky vong", "tang gia", "giam gia", "ban thao", "tang truong",
}
_VI_POS = {
    "tang": 1, "tang manh": 1.5, "tang truong": 1.5, "tich cuc": 1.5,
    "loi nhuan": 1, "lai": 1, "vuot": 1, "vuot ky vong": 2, "ky luc": 2,
    "hoi phuc": 1.5, "khai quan": 1, "tang gia": 1.5, "doanh thu tang": 1.5,
    "thanh cong": 1.5, "manh": 0.5,
}
_VI_NEG = {
    "giam": 1, "giam manh": 1.5, "giam gia": 1.5, "tieu cuc": 1.5,
    "thua lo": 2, "lo": 1, "cat": 1, "duoi ky vong": 1.5, "ban thao": 2,
    "rui ro": 1, "ap luc": 1, "suy giam": 1.5, "canh bao": 1.5,
    "suy yeu": 1.5, "that bai": 1.5, "giam du bao": 2, "giam doanh thu": 1.5,
}
_VI_NEGATORS = {"khong", "chua", "chang", "khong the"}


def _fold_vietnamese(text: str) -> str:
    text = text.lower().replace("đ", "d")
    return "".join(c for c in unicodedata.normalize("NFD", text) if not unicodedata.combining(c))


_EN_STOP = frozenset("the a an of to in on for and or is are was were be been with at by from as that this it its "
                     "after before over under says said will would could amid new more than into".split())
_FOREIGN_STOP = {
    "es": frozenset("el la los las de del y en un una por con para que se su sus al como más".split()),
    "fr": frozenset("le la les des du et en un une pour avec que qui dans sur au aux est sont".split()),
    "de": frozenset("der die das den dem und ist nicht ein eine mit für auf von zu im bei sich auch".split()),
    "pt": frozenset("o os as do da dos das e em um uma para com que não se mais pelo pela".split()),
    "it": frozenset("il lo gli di del della e in un una per con che non sono più".split()),
}
_VI_UNIQUE = re.compile(r"[ăâđêôơưĂÂĐÊÔƠƯảạấầẩẫậắằẳẵặẻẽẹếềểễệỉĩịỏọốồổỗộớờởỡợủũụứừửữựỳỷỹỵ]")
_NON_LATIN = re.compile(r"[\u0400-\u04FF\u0590-\u06FF\u0900-\u0DFF\u0E00-\u0E7F\u3040-\u30FF\u3400-\u9FFF\uAC00-\uD7AF]")


def detect_language(text: str) -> str:
    """Nhận diện ngôn ngữ ở mức thô, đủ để chặn FinBERT (chỉ tiếng Anh) nhận văn bản không phù hợp.

    Trả về "vi" (tiếng Việt), "en" (tiếng Anh) hoặc "other" (chữ viết không phải Latin hoặc
    đa số từ chức năng thuộc es/fr/de/pt/it). Văn bản quá ngắn/không đủ tín hiệu được coi là "en".
    """
    # Chỉ dùng ký tự ĐẶC TRƯNG tiếng Việt (á, é, í, ó, ú, ã, õ... dùng chung với Tây Ban Nha/Bồ Đào Nha/Pháp nên bỏ ra)
    if _VI_UNIQUE.search(text):
        return "vi"
    folded = _fold_vietnamese(text)
    if any(f" {hint} " in f" {folded} " for hint in _VI_HINTS):
        return "vi"
    letters = [c for c in text if c.isalpha()]
    if letters and len(_NON_LATIN.findall(text)) / len(letters) > 0.3:
        return "other"
    words = re.findall(r"[a-zà-ÿ']+", text.lower())
    if len(words) >= 4:
        en_hits = sum(w in _EN_STOP for w in words)
        best_lang, best_hits = max(((lang, sum(w in sw for w in words)) for lang, sw in _FOREIGN_STOP.items()),
                                   key=lambda item: item[1])
        if best_hits >= 2 and best_hits > en_hits:
            return "other"
    return "en"


class LexiconAnalyzer:
    supported_languages = frozenset({"en", "vi"})

    def __init__(self) -> None:
        self.name = "lexicon"

    @staticmethod
    def _raw_score(text: str) -> float:
        is_vietnamese = detect_language(text) == "vi"
        low = _fold_vietnamese(text) if is_vietnamese else text.lower()
        total = 0.0
        phrases = {**PHRASES, **(_VI_POS | {k: -v for k, v in _VI_NEG.items()} if is_vietnamese else {})}
        for ph, val in sorted(phrases.items(), key=lambda item: len(item[0]), reverse=True):
            if ph in low:
                total += val
                low = low.replace(ph, " ")
        toks = _TOK.findall(low)
        pos = POS | (_VI_POS if is_vietnamese else {})
        neg = NEG | (_VI_NEG if is_vietnamese else {})
        negators = NEGATORS | (_VI_NEGATORS if is_vietnamese else set())
        for i, w in enumerate(toks):
            val = pos.get(w, 0.0) - neg.get(w, 0.0)
            if not val:
                continue
            if any(t in negators or t.endswith("n't") for t in toks[max(0, i - 2):i]):
                val = -0.8 * val  # phủ định đảo cực và giảm nhẹ độ mạnh
            total += val
        return total

    def analyze(self, texts: list[str]) -> list[dict]:
        out = []
        for t in texts:
            x = self._raw_score(t)
            s = x / math.sqrt(x * x + 4.0)          # nén về (-1, 1); 1 từ trọng số 1 -> 0.45
            conf = min(abs(s) * 1.6, 0.95)           # |s| < 0.31 thì vẫn là trung tính
            p_neu = 1.0 - conf
            out.append(_result(conf if s < 0 else 0.0, p_neu, conf if s > 0 else 0.0, self.name))
        return out


def supports_language(analyzer, language: str) -> bool:
    """Bộ phân tích có xử lý được ngôn ngữ này không (bộ phân tích tự định nghĩa không khai báo = nhận tất cả)."""
    supported = getattr(analyzer, "supported_languages", None)
    return True if supported is None else language in supported


# ============================================================ chọn bộ phân tích
def get_analyzer(name: str | None = None):
    name = (name or cfg.SENTIMENT_MODEL).lower()
    if name == "lexicon":
        return LexiconAnalyzer()
    if name == "finbert":
        return FinBertAnalyzer()
    try:  # auto
        return FinBertAnalyzer()
    except Exception as exc:  # thiếu thư viện, không tải được mô hình, hết RAM...
        log.warning("Không khởi tạo được FinBERT (%s); dùng bộ phân tích từ điển thay thế.", exc)
        return LexiconAnalyzer()
