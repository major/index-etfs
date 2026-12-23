"""Tests for the iShares CSV adapter."""

import io
from pathlib import Path
from unittest.mock import patch

import polars as pl
import pytest

from index_etfs.providers import ishares
from index_etfs.sources import filter_and_clean

FIXTURE = Path(__file__).parent / "fixtures" / "ishares_holdings.csv"


def test_load_ishares_csv_parses_after_nine_preamble_rows() -> None:
    """Parse the iShares CSV columns after its nine preamble rows."""
    # Arrange
    url = "https://example.com/ishares.csv"
    fixture = io.BytesIO(FIXTURE.read_bytes())

    # Act
    with patch("index_etfs.providers.ishares.read_url", return_value=fixture) as mock_read_url:
        holdings = ishares.load(url)

    cleaned = filter_and_clean(holdings, "ishares")

    # Assert
    mock_read_url.assert_called_once_with(url)
    assert holdings.columns == ["Ticker", "Name", "Weight", "Market Currency"]
    assert holdings.row(0) == ("ZETA", "Zeta Inc", 3.25, "USD")
    assert cleaned["Ticker"].to_list() == ["AAA", "BRK/B", "ZETA"]


def test_load_ishares_csv_renames_market_weight_when_weight_percent_is_absent() -> None:
    """Use the verified IAI Market Weight column when Weight (%) is absent."""
    # Arrange
    url = "https://example.com/iai.csv"
    payload = b"preamble\n" * 9 + (
        b"Ticker,Name,Market Weight,Market Currency\n"
        b"IAI,Test Holdings,0.75,USD\n"
    )

    # Act
    with patch("index_etfs.providers.ishares.read_url", return_value=io.BytesIO(payload)):
        holdings = ishares.load(url)

    # Assert
    assert holdings.columns == ["Ticker", "Name", "Weight", "Market Currency"]
    assert holdings.row(0) == ("IAI", "Test Holdings", 0.75, "USD")


def test_load_ishares_csv_ignores_unprojected_price_inference() -> None:
    """Ignore comma-formatted values in unused columns beyond inference samples."""
    # Arrange
    url = "https://example.com/ishares.csv"
    rows = [
        f"TICKER{index},Holding {index},{index + 0.5},USD,1234.56"
        for index in range(100)
    ]
    rows.append('LAST,Last Holding,10.5,USD,"1,234.56"')
    csv_text = "Ticker,Name,Weight (%),Market Currency,Price\n" + "\n".join(rows)
    payload = b"preamble\n" * 9 + csv_text.encode() + b"\n"

    # Act
    with patch("index_etfs.providers.ishares.read_url", return_value=io.BytesIO(payload)):
        holdings = ishares.load(url)

    # Assert
    assert holdings.columns == ["Ticker", "Name", "Weight", "Market Currency"]
    assert holdings.height == 101
    assert holdings.schema["Weight"] == pl.Float64
    assert holdings["Weight"][-1] == 10.5


def test_load_ishares_csv_rejects_missing_weight_columns() -> None:
    """Reject iShares CSV schemas that contain neither supported weight column."""
    # Arrange
    url = "https://example.com/ishares.csv"
    payload = b"preamble\n" * 9 + (
        b"Ticker,Name,Market Currency\n"
        b"AAA,Example,USD\n"
    )

    # Act and assert
    with (
        patch("index_etfs.providers.ishares.read_url", return_value=io.BytesIO(payload)),
        pytest.raises(ValueError, match=r"Weight \(%\) or Market Weight"),
    ):
        ishares.load(url)


def test_ishares_excludes_placeholders_and_non_usd_rows() -> None:
    payload = b"preamble\n" * 9 + (
        b"Ticker,Name,Weight (%),Market Currency\n"
        b"AAPL,Apple Inc,2.5,USD\n"
        b"MSFT,Microsoft,2.0,USD\n"
        b"-,Cash,0.1,USD\n"
        b"GOOGL,Alphabet,1.8,GBP\n"
    )
    with patch("index_etfs.providers.ishares.read_url", return_value=io.BytesIO(payload)):
        holdings = ishares.load("https://example.com/ishares.csv")

    assert holdings["Ticker"].to_list() == ["AAPL", "MSFT"]
