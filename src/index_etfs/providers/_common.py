"""Shared HTTP and schema helpers for provider adapters."""

import io
import urllib.request

import polars as pl

from ..http import fetch_bytes

FIREFOX_HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64; rv:140.0) Gecko/20100101 Firefox/140.0",
    "Accept": "*/*",
    "Accept-Language": "en-US,en;q=0.5",
}


def read_url(url: str) -> io.BytesIO:
    """Read a URL with browser-ish headers."""
    request = urllib.request.Request(url, headers=FIREFOX_HEADERS)
    return io.BytesIO(fetch_bytes(request))


def require_ticker_column(df: pl.DataFrame) -> None:
    """Require a string Ticker column before running ticker expressions."""
    if "Ticker" not in df.columns:
        raise ValueError("Holdings data is missing the required 'Ticker' column")
    if df.schema["Ticker"] != pl.String:
        raise ValueError(f"Ticker column must have string dtype, got {df.schema['Ticker']}")
