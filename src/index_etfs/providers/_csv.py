"""Shared CSV and ticker helpers for specialty ETF provider feeds."""

import csv
import io
import re

import polars as pl

SPECIALTY_USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64; rv:140.0) Gecko/20100101 Firefox/140.0"
)
TICKER_PATTERN = re.compile(r"[A-Z][A-Z0-9]*(?:[.-][A-Z])?")
NON_EQUITY_TICKERS = frozenset({"CASH", "USD", "TOTAL", "SUBTOTAL", "PRIVATE"})


def _read_csv_records(
    payload: bytes, provider: str, required_columns: frozenset[str]
) -> tuple[list[str], list[dict[str, str]]]:
    """Decode a provider CSV and validate its header and row widths."""
    reader = csv.reader(io.StringIO(payload.decode("utf-8-sig"), newline=""), strict=True)
    header = next(reader, None)
    if not header:
        raise ValueError(f"{provider} CSV is missing its required header")

    columns = [column.strip().casefold() for column in header]
    if len(columns) != len(set(columns)):
        raise ValueError(f"{provider} CSV has duplicate column names")

    missing_columns = sorted(required_columns - set(columns))
    if missing_columns:
        missing = ", ".join(missing_columns)
        raise ValueError(f"{provider} CSV is missing required columns: {missing}")

    records = []
    for row_number, values in enumerate(reader, start=2):
        if not values or (len(values) == 1 and not values[0].strip()):
            continue
        if len(values) != len(columns):
            raise ValueError(f"{provider} CSV has a malformed row at line {row_number}")
        records.append(dict(zip(columns, values, strict=True)))
    return columns, records


def _ticker_or_none(value: str) -> str | None:
    """Normalize a ticker and reject symbols outside the supported listing shape."""
    ticker = value.strip().upper().replace("/", ".")
    if (
        len(ticker) > 10
        or TICKER_PATTERN.fullmatch(ticker) is None
        or ticker in NON_EQUITY_TICKERS
    ):
        return None
    return ticker


def _ticker_frame(tickers: list[str]) -> pl.DataFrame:
    """Build a frame that always has one string-typed Ticker column."""
    return pl.DataFrame({"Ticker": tickers}, schema={"Ticker": pl.String})
