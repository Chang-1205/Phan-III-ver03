"""Shared stock-symbol configuration for price and news pipelines."""
from __future__ import annotations

import os
import re
import tempfile
from pathlib import Path

MAX_SYMBOLS = 30  # giới hạn WebSocket của gói Alpaca Basic (miễn phí)
_SYMBOL_PATTERN = re.compile(r"^[A-Z0-9][A-Z0-9.-]{0,14}$")
ENV_PATH = Path(__file__).resolve().parents[1] / ".env"


def parse_symbols(value: str) -> list[str]:
    tokens = [token.strip().upper() for token in value.split(",") if token.strip()]
    if not tokens:
        raise ValueError("SYMBOLS phải chứa ít nhất một mã cổ phiếu, phân cách bằng dấu phẩy.")

    invalid = [token for token in tokens if not _SYMBOL_PATTERN.fullmatch(token)]
    if invalid:
        raise ValueError(
            "Mã cổ phiếu không hợp lệ trong SYMBOLS: " + ", ".join(invalid)
            + ". Chỉ dùng chữ A-Z, số 0-9, dấu chấm hoặc gạch nối."
        )

    return list(dict.fromkeys(tokens))


def experiment_symbol_count() -> int:
    """0 = không ép số lượng mã (người dùng chọn tự do trên Streamlit)."""
    return 0


def assert_experiment_symbols(symbols: list[str] | None = None) -> list[str]:
    """Các dịch vụ gọi khi khởi động: cần từ 1 đến MAX_SYMBOLS mã."""
    symbols = configured_symbols() if symbols is None else list(dict.fromkeys(symbols))
    if not 1 <= len(symbols) <= MAX_SYMBOLS:
        raise ValueError(f"Cần chọn từ 1 đến {MAX_SYMBOLS} mã cổ phiếu, hiện có {len(symbols)}.")
    return symbols


def configured_symbols(env_path: Path = ENV_PATH) -> list[str]:
    if env_path.exists():
        try:
            from dotenv import dotenv_values
        except ImportError:
            dotenv_values = None
        if dotenv_values is not None:
            values = dotenv_values(env_path)
            if "SYMBOLS" in values:
                value = values.get("SYMBOLS") or ""
                return parse_symbols(value) if value.strip() else []
        else:
            for line in env_path.read_text(encoding="utf-8").splitlines():
                key, separator, value = line.partition("=")
                if separator and key.strip() == "SYMBOLS":
                    value = value.strip().strip("\"'")
                    return parse_symbols(value) if value else []

    value = os.getenv("SYMBOLS")
    return parse_symbols(value) if value and value.strip() else []


def save_symbols(value: str, env_path: Path = ENV_PATH, ) -> list[str]:
    symbols = parse_symbols(value)
    assert_experiment_symbols(symbols)
    lines = env_path.read_text(encoding="utf-8").splitlines() if env_path.exists() else []
    output: list[str] = []
    replaced = False
    for line in lines:
        key, separator, _ = line.partition("=")
        if separator and key.strip() == "SYMBOLS":
            if not replaced:
                output.append(f"SYMBOLS={','.join(symbols)}")
                replaced = True
        else:
            output.append(line)
    if not replaced:
        output.append(f"SYMBOLS={','.join(symbols)}")

    env_path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_path = tempfile.mkstemp(dir=env_path.parent, suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as temp_file:
            temp_file.write("\n".join(output).rstrip() + "\n")
        os.replace(temp_path, env_path)
    finally:
        if os.path.exists(temp_path):
            os.unlink(temp_path)
    return symbols
