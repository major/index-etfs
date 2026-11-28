"""Load Nasdaq-100 symbols from Nasdaq's public JSON endpoint."""

import json

import polars as pl

from ._common import read_url


def load_nasdaq_json(url: str) -> pl.DataFrame:
    """Load Nasdaq-100 symbols from Nasdaq's public JSON endpoint."""
    rows = json.load(read_url(url)).get("data", {}).get("data", {}).get("rows")
    if not rows:
        raise ValueError("Nasdaq response did not contain any Nasdaq-100 rows")

    tickers = [row["symbol"].strip().replace("/", ".") for row in rows if row.get("symbol")]
    if not tickers:
        raise ValueError("Nasdaq response did not contain any symbols")

    return pl.DataFrame({"Ticker": tickers})
