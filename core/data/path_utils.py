"""Helpers for canonical market-data storage paths."""
from __future__ import annotations

import re
from pathlib import Path
from typing import List


_KNOWN_QUOTES = ("USDT", "USDC", "USD", "BTC", "ETH", "BNB")


def validate_market_path(exchange: str, symbol: str, timeframe: str) -> None:
    if not (re.fullmatch(r"[a-zA-Z0-9_-]+", exchange)
            and re.fullmatch(r"[\w-]+(?:/[\w-]+)?(?::[\w-]+)?", symbol)
            and re.fullmatch(r"[1-9][0-9]*[smhdwM]", timeframe)):
        raise ValueError("Invalid market data path component")


def checked_child(root: Path, *parts: str) -> Path:
    if any(not re.fullmatch(r"[\w.-]+", part) or part in (".", "..") for part in parts):
        raise ValueError("Invalid storage component")
    child = Path(root).joinpath(*parts)
    if not child.resolve().is_relative_to(Path(root).resolve()):
        raise ValueError("Storage path outside root")
    return child


def normalize_symbol(symbol: str) -> str:
    raw = str(symbol or "").strip().upper()
    if not raw:
        return ""
    if ":" in raw:
        raw = raw.split(":", 1)[0]
    raw = raw.replace("-", "/").replace("_", "/")
    if "/" not in raw:
        for quote in _KNOWN_QUOTES:
            if raw.endswith(quote) and len(raw) > len(quote):
                return f"{raw[:-len(quote)]}/{quote}"
        return raw
    base, quote = [part.strip() for part in raw.split("/", 1)]
    if not base or not quote:
        return ""
    return f"{base}/{quote}"


def canonical_symbol_dirname(symbol: str) -> str:
    normalized = normalize_symbol(symbol)
    if not normalized:
        return ""
    return normalized.replace("/", "_")


def symbol_from_storage_dirname(folder_name: str) -> str:
    return normalize_symbol(folder_name)


def candidate_symbol_dirnames(symbol: str) -> List[str]:
    raw = str(symbol or "").strip().upper()
    normalized = normalize_symbol(symbol)
    candidates: List[str] = []

    def add(value: str) -> None:
        text = str(value or "").strip()
        if text and text not in candidates:
            candidates.append(text)

    canonical = canonical_symbol_dirname(symbol)
    add(canonical)
    if ":" not in raw:
        add(raw.replace("/", "_"))
    if normalized:
        add(normalized.replace("/", ""))
        add(normalized.replace("/", "-"))
    return candidates


def canonical_symbol_dir(storage_root: Path, exchange: str, symbol: str) -> Path:
    return checked_child(storage_root, exchange.lower(), canonical_symbol_dirname(symbol))


def candidate_symbol_dirs(storage_root: Path, exchange: str, symbol: str) -> List[Path]:
    return [checked_child(storage_root, exchange.lower(), d) for d in candidate_symbol_dirnames(symbol) if d]
