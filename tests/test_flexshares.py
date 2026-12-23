"""Tests for the FlexShares CSV adapter."""

from unittest.mock import patch

import polars as pl
import pytest

from index_etfs.providers import flexshares

FLEXSHARES_HEADER = (
    "Date,CUSIP,ISIN,SEDOL,Name,Ticker,Market Value-Local,Market Value-Base,"
    "Fund Weight %,Shares Held,Coupon,Maturity,Sector Type,Country\n"
)


def _mock_fetch(payload: bytes):
    """Return a fetch_bytes mock that captures the request made by a loader."""
    return patch("index_etfs.providers.flexshares.fetch_bytes", return_value=payload)


def test_load_flexshares_csv_filters_cash_and_foreign_qualified_tickers() -> None:
    """Keep listed equities and return a string-only ticker frame."""
    # Arrange
    payload = (
        FLEXSHARES_HEADER
        + "2026-01-01,1,1,1,Microsoft Corp,MSFT,1,1,1,1,,,Technology,US\n"
        + "2026-01-01,2,2,2,Cash and Cash Equivalents,CSH,1,1,1,1,,,Cash,US\n"
        + "2026-01-01,3,3,3,Foreign issuer,ABC US,1,1,1,1,,,Equity,GB\n"
        + "2026-01-01,4,4,4,Berkshire Hathaway Inc,BKR/B,1,1,1,1,,,Equity,US\n"
        + "2026-01-01,5,5,5,Missing symbol,,1,1,1,1,,,Equity,US\n"
    ).encode()
    url = "https://example.com/flexshares.csv"

    # Act
    with _mock_fetch(payload) as mock_fetch:
        holdings = flexshares.load(url)

    # Assert
    request = mock_fetch.call_args.args[0]
    assert request.full_url == url
    assert request.get_header("User-agent")
    assert holdings.columns == ["Ticker"]
    assert holdings.schema == {"Ticker": pl.String}
    assert holdings["Ticker"].to_list() == ["MSFT", "BKR.B"]


@pytest.mark.parametrize(
    ("name", "ticker", "expected"),
    [
        ("Cash and Cash Equivalents", "CSH", []),
        ("CASH equivalents", "CSH", []),
        ("U.S. Dollar", "USDX", []),
        ("Foreign Currency", "FCY", []),
        ("Currency", "CUR", []),
        ("FirstCash Holdings Inc", "FCFS", ["FCFS"]),
    ],
)
def test_load_flexshares_csv_matches_cash_names_without_rejecting_firstcash(
    name: str, ticker: str, expected: list[str]
) -> None:
    """Filter whole-word cash descriptions but retain FirstCash equity."""
    # Arrange
    payload = (
        FLEXSHARES_HEADER
        + f"2026-01-01,1,1,1,{name},{ticker},1,1,1,1,,,Equity,US\n"
    ).encode()

    # Act
    with _mock_fetch(payload):
        holdings = flexshares.load("https://example.com/flexshares.csv")

    # Assert
    assert holdings["Ticker"].to_list() == expected


def test_load_flexshares_csv_requires_ticker_header() -> None:
    """Reject a FlexShares CSV without its required ticker column."""
    # Arrange
    payload = b"Date,Name\n2026-01-01,Example Corp\n"

    # Act and assert
    with _mock_fetch(payload), pytest.raises(ValueError, match="ticker"):
        flexshares.load("https://example.com/flexshares.csv")


def test_load_flexshares_csv_returns_typed_empty_frame() -> None:
    """Keep the ticker column string-typed when no rows qualify."""
    # Arrange
    payload = (FLEXSHARES_HEADER + "2026-01-01,1,1,1,Cash,CSH,1,1,1,1,,,Cash,US\n").encode()

    # Act
    with _mock_fetch(payload):
        holdings = flexshares.load("https://example.com/flexshares.csv")

    # Assert
    assert holdings.schema == {"Ticker": pl.String}
    assert holdings.is_empty()
