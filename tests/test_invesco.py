"""Tests for parsing Invesco's JSON holdings feed."""

import json
import urllib.request
from pathlib import Path
from unittest.mock import patch

import polars as pl
import pytest

from index_etfs.catalog import ETF_CONFIGS
from index_etfs.providers.invesco import load as load_invesco_json
from index_etfs.sources import load_holdings


def test_sphq_catalog_loads_invesco_equity_holdings() -> None:
    """Load SPHQ from its issuer feed and omit the currency position."""
    # Arrange
    fixture = Path(__file__).parent / "fixtures" / "invesco_sphq.json"
    config = ETF_CONFIGS["sphq"]
    url = "https://dng-api.invesco.com/cache/v1/accounts/en_US/shareclasses/46137V241/holdings/fund?idType=cusip&productType=ETF"

    # Act
    with patch("index_etfs.providers.invesco.fetch_bytes", return_value=fixture.read_bytes()) as fetch:
        holdings = load_holdings(config)

    # Assert
    assert fetch.call_args.args[0].full_url == url
    assert holdings["Ticker"].to_list() == ["MA"]


@pytest.mark.parametrize(
    ("symbol", "cusip", "equity"),
    [("sphb", "46138E370", "NVDA"), ("splv", "46138E354", "O")],
)
def test_invesco_factor_etf_loads_equity_holdings(
    symbol: str, cusip: str, equity: str
) -> None:
    """Resolve each fund's distinct feed and exclude non-equity positions."""
    fixture = Path(__file__).parent / "fixtures" / f"invesco_{symbol}.json"
    url = (
        "https://dng-api.invesco.com/cache/v1/accounts/en_US/shareclasses/"
        f"{cusip}/holdings/fund?idType=cusip&productType=ETF"
    )
    responses = {url: fixture.read_bytes()}

    def fetch(request: urllib.request.Request) -> bytes:
        """Serve only a request for the matching fund's published endpoint."""
        return responses[request.full_url]

    with patch("index_etfs.providers.invesco.fetch_bytes", side_effect=fetch):
        holdings = load_holdings(ETF_CONFIGS[symbol])

    assert holdings["Ticker"].to_list() == [equity]


def _holding(ticker: str | None, security_type: str | None, currency: str | None) -> dict:
    """Return one compact Invesco holding record."""
    return {
        "ticker": ticker,
        "securityTypeCode": security_type,
        "currency": currency,
    }


def test_load_invesco_json_keeps_supported_us_equity_symbols() -> None:
    """Retain the supported equity types and normalize slash share classes."""
    # Arrange
    url = "https://example.com/invesco.json"
    payload = {
        "metadata": {"asOfDate": "2026-01-01"},
        "holdings": [
            _holding("MSFT", "COM", "USD"),
            _holding("ABC/A", "ADR", "USD"),
            _holding("XYZ", "DR", "USD"),
            _holding("REIT1", "REIT", "USD"),
            _holding("CASH", "CASH", "USD"),
            _holding("7203 JP", "COM", "JPY"),
            _holding("TOO-LONG-SYMBOL", "COM", "USD"),
            _holding("lower", "COM", "USD"),
            _holding(None, "COM", "USD"),
            _holding("NULLTYPE", None, "USD"),
            _holding("NULLCURRENCY", "COM", None),
        ],
    }

    # Act
    with patch("index_etfs.providers.invesco.fetch_bytes", return_value=json.dumps(payload).encode()) as fetch:
        holdings = load_invesco_json(url)

    # Assert
    fetch.assert_called_once()
    request = fetch.call_args.args[0]
    assert request.full_url == url
    assert request.get_header("User-agent")
    assert holdings.columns == ["Ticker"]
    assert holdings.schema == {"Ticker": pl.String}
    assert holdings["Ticker"].to_list() == ["MSFT", "ABC.A", "XYZ", "REIT1"]


@pytest.mark.parametrize(
    ("payload", "message"),
    [
        ({"metadata": {}}, "holdings"),
        ({"holdings": [{}]}, "ticker"),
        ({"holdings": [{"ticker": "ABC", "currency": "USD"}]}, "securityTypeCode"),
        ({"holdings": [{"ticker": "ABC", "securityTypeCode": "COM"}]}, "currency"),
    ],
)
def test_load_invesco_json_rejects_missing_required_fields(payload: dict, message: str) -> None:
    """Fail clearly when the feed or a holding omits required fields."""
    # Arrange
    url = "https://example.com/invesco.json"

    # Act and assert
    with (
        patch("index_etfs.providers.invesco.fetch_bytes", return_value=json.dumps(payload).encode()),
        pytest.raises(ValueError, match=message),
    ):
        load_invesco_json(url)


def test_load_invesco_json_returns_empty_string_typed_frame_without_equities() -> None:
    """Return a typed empty ticker column when no valid equities are present."""
    # Arrange
    url = "https://example.com/invesco.json"
    payload = {"metadata": {}, "holdings": [_holding("CASH", "CASH", "USD")]}

    # Act
    with patch("index_etfs.providers.invesco.fetch_bytes", return_value=json.dumps(payload).encode()):
        holdings = load_invesco_json(url)

    # Assert
    assert holdings.columns == ["Ticker"]
    assert holdings.schema == {"Ticker": pl.String}
    assert holdings.is_empty()
