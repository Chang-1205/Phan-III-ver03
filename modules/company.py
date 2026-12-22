"""Kiểm tra mã cổ phiếu người dùng nhập và tự tạo tên công ty (alias) để lọc tin liên quan."""
import json, re

from modules.service_manager import ROOT, env
from modules.sentiment import config as ncfg
from modules.symbols import assert_experiment_symbols, parse_symbols, save_symbols

_SUFFIX = re.compile(r"\b(common (stock|shares)|class [a-z]|ordinary shares|american depositary.*|incorporated|inc|corporation|corp|"
                     r"company|co|limited|ltd|plc|holdings?|group|the)\b\.?|\.com\b|[,()]", re.I)


def short_name(full: str) -> str:
    return " ".join(_SUFFIX.sub(" ", full).split()).strip(" .&").lower()


def apply_symbols(symbols: list[str]) -> list[str]:
    """Xác minh các mã với Alpaca, bổ sung aliases.json rồi lưu vào .env."""
    symbols = parse_symbols(",".join(symbols))
    assert_experiment_symbols(symbols)
    from alpaca.trading.client import TradingClient
    e = env()
    client = TradingClient(e.get("ALPACA_API_KEY"), e.get("ALPACA_API_SECRET"), paper=True)
    path = ROOT / "aliases.json"
    aliases = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
    for symbol in symbols:
        try:
            asset = client.get_asset(symbol)
        except Exception as exc:
            raise ValueError(f"Không xác minh được mã {symbol} với Alpaca: {exc}") from exc
        if not asset.tradable:
            raise ValueError(f"Mã {symbol} hiện không giao dịch được.")
        if not ncfg.load_aliases().get(symbol) and short_name(asset.name or ""):
            aliases[symbol] = [short_name(asset.name)]
    path.write_text(json.dumps(aliases, ensure_ascii=False, indent=2), encoding="utf-8")
    return save_symbols(",".join(symbols))
