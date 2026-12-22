"""Persist Streamlit dashboard preferences without storing credentials."""
from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path

def _validate(settings: dict) -> None:
    if not isinstance(settings.get("auto_refresh"), bool):
        raise ValueError("auto_refresh must be a boolean.")
    if type(settings.get("refresh_interval_s")) is not int or not 5 <= settings["refresh_interval_s"] <= 60:
        raise ValueError("refresh_interval_s must be an integer from 5 to 60.")
    if not isinstance(settings.get("model"), str):
        raise ValueError("model must be a string.")
    symbols = settings.get("symbols")
    if not isinstance(symbols, list) or not all(isinstance(symbol, str) for symbol in symbols):
        raise ValueError("symbols must be a list of strings.")
    if len(symbols) != len(set(symbols)):
        raise ValueError("symbols must not contain duplicates.")
    if type(settings.get("half_life_minutes")) is not int or not 5 <= settings["half_life_minutes"] <= 120:
        raise ValueError("half_life_minutes must be an integer from 5 to 120.")


def load_dashboard_settings(path: Path, available_symbols: list[str]) -> dict:
    defaults = {
        "auto_refresh": True,
        "refresh_interval_s": 15,
        "model": "finbert",
        "symbols": available_symbols.copy(),
        "half_life_minutes": 30,
    }
    if not path.exists():
        return defaults

    try:
        saved = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"Không đọc được cài đặt dashboard ở {path}: {exc}") from exc
    if not isinstance(saved, dict):
        raise ValueError("Cài đặt dashboard phải là một đối tượng JSON.")

    saved.pop("min_relevance", None)
    settings = {**defaults, **saved}
    _validate(settings)
    selected = [symbol for symbol in available_symbols if symbol in settings["symbols"]]
    settings["symbols"] = selected or available_symbols.copy()
    return settings


def save_dashboard_settings(settings: dict, path: Path) -> None:
    _validate(settings)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_path = tempfile.mkstemp(dir=path.parent, suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as temp_file:
            json.dump(settings, temp_file, ensure_ascii=False, indent=2)
            temp_file.write("\n")
        os.replace(temp_path, path)
    finally:
        if os.path.exists(temp_path):
            os.unlink(temp_path)
