"""Load and filter FlexShares ETF holdings CSV files."""

import re
import urllib.request

import polars as pl

from ..http import fetch_bytes
from ._csv import (
    SPECIALTY_USER_AGENT,
    _read_csv_records,
    _ticker_frame,
    _ticker_or_none,
)


def _is_flexshares_cash_name(name: str) -> bool:
    """Identify whole-word cash and exact currency descriptions."""
    normalized = " ".join(name.casefold().split())
    return re.search(r"\bcash\b", normalized) is not None or normalized in {
        "u.s. dollar",
        "us dollar",
        "foreign currency",
        "currency",
    }


def load_flexshares_csv(url: str) -> pl.DataFrame:
    """Fetch FlexShares holdings and return only valid equity ticker symbols."""
    request = urllib.request.Request(url, headers={"User-Agent": SPECIALTY_USER_AGENT})
    payload = fetch_bytes(request)
    columns, records = _read_csv_records(payload, "FlexShares", frozenset({"ticker"}))
    has_name = "name" in columns

    tickers = []
    for record in records:
        ticker = _ticker_or_none(record["ticker"])
        if ticker is None:
            continue
        if has_name and _is_flexshares_cash_name(record["name"]):
            continue
        tickers.append(ticker)
    return _ticker_frame(tickers)
