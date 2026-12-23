"""Tests for the Nasdaq constituents adapter."""

import io
import json
from pathlib import Path
from unittest.mock import patch

import pytest

from index_etfs.providers import nasdaq
from index_etfs.sources import filter_and_clean

FIXTURE = Path(__file__).parent / "fixtures" / "nasdaq_symbols.json"


def test_load_nasdaq_json_normalizes_only_provider_symbols() -> None:
    """Strip Nasdaq symbols and replace slashes before cleaning holdings."""
    # Arrange
    url = "https://example.com/nasdaq.json"
    fixture = io.BytesIO(FIXTURE.read_bytes())

    # Act
    with patch("index_etfs.providers.nasdaq.read_url", return_value=fixture) as mock_read_url:
        holdings = nasdaq.load(url)

    cleaned = filter_and_clean(holdings, "nasdaq")

    # Assert
    mock_read_url.assert_called_once_with(url)
    assert holdings["Ticker"].to_list() == [
        "MSFT",
        "BRK.B",
        "AAA",
        "BRK.B",
        "WITH SPACE",
        "WITH_UNDERSCORE",
    ]
    assert cleaned["Ticker"].to_list() == ["AAA", "BRK.B", "MSFT"]


@pytest.mark.parametrize(
    ("payload", "message"),
    [
        (b'{"data":{}}', "Nasdaq response"),
        (b'{"data":{"data":{"rows":[]}}}', "Nasdaq response"),
        (b'{"data":{"data":{"rows":[{}]}}}', "symbols"),
    ],
)
def test_load_nasdaq_json_rejects_missing_or_empty_symbols(payload: bytes, message: str) -> None:
    """Reject Nasdaq responses without usable rows or symbols."""
    # Arrange
    url = "https://example.com/nasdaq.json"

    # Act and assert
    with patch(
        "index_etfs.providers.nasdaq.read_url", return_value=io.BytesIO(payload)
    ), pytest.raises(ValueError, match=message):
        nasdaq.load(url)


def test_load_nasdaq_json_rejects_invalid_json() -> None:
    """Allow malformed JSON to fail with the decoder's error."""
    # Arrange
    url = "https://example.com/nasdaq.json"

    # Act and assert
    with patch(
        "index_etfs.providers.nasdaq.read_url", return_value=io.BytesIO(b"not JSON")
    ), pytest.raises(json.JSONDecodeError):
        nasdaq.load(url)
