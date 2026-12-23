"""Tests for the Tema holdings-page and CSV adapter."""

from unittest.mock import patch

import polars as pl
import pytest

from index_etfs.providers import tema

TEMA_HEADER = (
    "holdings_date,ticker,cusip,proper_name,shares,market_value,percent_of_nav,"
    "is_cash,country,sector\n"
)


def test_load_tema_csv_discovers_current_holdings_link_and_filters_rows() -> None:
    """Discover the dated official CSV URL and exclude cash and private rows."""
    # Arrange
    html = b"""
        <html><a href="/hubfs/Website/Holdings/VOLT-holdings-20991231.csv?download=1&amp;x=2">
        Download</a></html>
    """
    csv_payload = (
        TEMA_HEADER
        + "2026-01-01,MSFT,1,Microsoft Corp,10,100,1,false,US,Technology\n"
        + "2026-01-01,BRK/B,2,Berkshire Hathaway Inc,10,100,1,false,US,Financials\n"
        + "2026-01-01,CASH,3,Cash,10,100,1,TrUe,US,Cash\n"
        + "2026-01-01,PRIV,4,Private company exposure,10,100,1,false,US,Technology\n"
        + "2026-01-01,ABC LN,5,Foreign issuer,10,100,1,false,GB,Technology\n"
        + "2026-01-01,,6,Unlisted issuer,10,100,1,false,US,Technology\n"
    ).encode()
    page_url = "https://temaetfs.com/volt"

    # Act
    with patch(
        "index_etfs.providers.tema.fetch_bytes", side_effect=[html, csv_payload]
    ) as mock_fetch:
        holdings = tema.load(page_url)

    # Assert
    requests = [call.args[0] for call in mock_fetch.call_args_list]
    assert requests[0].full_url == page_url
    assert requests[1].full_url == (
        "https://temaetfs.com/hubfs/Website/Holdings/"
        "VOLT-holdings-20991231.csv?download=1&x=2"
    )
    assert all(request.get_header("User-agent") for request in requests)
    assert holdings.columns == ["Ticker"]
    assert holdings.schema == {"Ticker": pl.String}
    assert holdings["Ticker"].to_list() == ["MSFT", "BRK.B"]


@pytest.mark.parametrize(
    "href",
    [
        "https://evil.example/hubfs/Website/Holdings/VOLT-holdings-20260101.csv",
        "https://temaetfs.com/other/VOLT-holdings-20260101.csv",
        "//evil.example/hubfs/Website/Holdings/VOLT-holdings-20260101.csv",
    ],
)
def test_load_tema_csv_rejects_nonofficial_download_links(href: str) -> None:
    """Fail closed when the page has no allowed official holdings CSV link."""
    # Arrange
    html = f'<a href="{href}">Download</a>'.encode()

    # Act and assert
    with (
        patch("index_etfs.providers.tema.fetch_bytes", return_value=html),
        pytest.raises(ValueError, match="official VOLT holdings CSV"),
    ):
        tema.load("https://temaetfs.com/volt")


def test_load_tema_csv_rejects_missing_required_columns() -> None:
    """Reject a discovered Tema CSV with a malformed schema."""
    # Arrange
    html = b'<a href="/hubfs/Website/Holdings/VOLT-holdings-20260101.csv">CSV</a>'
    csv_payload = b"holdings_date,ticker,proper_name\n2026-01-01,MSFT,Microsoft\n"

    # Act and assert
    with patch(
        "index_etfs.providers.tema.fetch_bytes", side_effect=[html, csv_payload]
    ), pytest.raises(ValueError, match="missing required columns"):
        tema.load("https://temaetfs.com/volt")


def test_load_tema_csv_returns_typed_empty_frame() -> None:
    """Keep a typed ticker column when all rows are cash holdings."""
    # Arrange
    html = b'<a href="/hubfs/Website/Holdings/VOLT-holdings-20260101.csv">CSV</a>'
    csv_payload = (
        TEMA_HEADER
        + "2026-01-01,CASH,1,Cash,10,100,1,true,US,Cash\n"
    ).encode()

    # Act
    with patch(
        "index_etfs.providers.tema.fetch_bytes", side_effect=[html, csv_payload]
    ):
        holdings = tema.load("https://temaetfs.com/volt")

    # Assert
    assert holdings.schema == {"Ticker": pl.String}
    assert holdings.is_empty()
