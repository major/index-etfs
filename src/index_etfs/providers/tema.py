"""Discover and load Tema's VOLT holdings CSV, returning equity tickers only."""

import html
import re
import urllib.request
from html.parser import HTMLParser
from urllib.parse import urljoin, urlparse

import polars as pl

from ..http import fetch_bytes
from ._csv import (
    SPECIALTY_USER_AGENT,
    _read_csv_records,
    _ticker_frame,
    _ticker_or_none,
)

TEMA_CSV_HOST = "temaetfs.com"
TEMA_CSV_PATH = re.compile(
    r"/hubfs/Website/Holdings/VOLT-holdings-[A-Za-z0-9_-]+\.csv"
)
TEMA_REQUIRED_COLUMNS = frozenset(
    {
        "holdings_date",
        "ticker",
        "cusip",
        "proper_name",
        "shares",
        "market_value",
        "percent_of_nav",
        "is_cash",
        "country",
        "sector",
    }
)


class _HrefParser(HTMLParser):
    """Collect href attribute values from an HTML page."""

    def __init__(self) -> None:
        """Initialize the parser with an empty list of links."""
        super().__init__()
        self.hrefs: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Save href attributes from each opening HTML tag."""
        for name, value in attrs:
            if name.casefold() == "href" and value is not None:
                self.hrefs.append(value)


def _find_tema_csv_url(page_url: str, page_html: str) -> str:
    """Find an official dated VOLT holdings CSV link in Tema page HTML."""
    parser = _HrefParser()
    parser.feed(page_html)
    for raw_href in parser.hrefs:
        candidate = urljoin(page_url, html.unescape(raw_href.strip()))
        parsed = urlparse(candidate)
        if (
            parsed.scheme.casefold() == "https"
            and parsed.netloc.casefold() == TEMA_CSV_HOST
            and TEMA_CSV_PATH.fullmatch(parsed.path) is not None
        ):
            return candidate
    raise ValueError("Tema page did not contain an official VOLT holdings CSV link")


def _is_true(value: str) -> bool:
    """Return whether a CSV boolean field uses a recognized true value."""
    return value.strip().casefold() in {"true", "1", "yes", "y"}


def load_tema_csv(url: str) -> pl.DataFrame:
    """Discover and load Tema's current VOLT CSV, returning equity tickers only."""
    page_request = urllib.request.Request(
        url, headers={"User-Agent": SPECIALTY_USER_AGENT}
    )
    page_html = fetch_bytes(page_request).decode("utf-8-sig")
    csv_url = _find_tema_csv_url(url, page_html)

    csv_request = urllib.request.Request(
        csv_url, headers={"User-Agent": SPECIALTY_USER_AGENT}
    )
    _, records = _read_csv_records(
        fetch_bytes(csv_request), "Tema", TEMA_REQUIRED_COLUMNS
    )

    tickers = []
    for record in records:
        if _is_true(record["is_cash"]):
            continue
        if "private" in record["proper_name"].casefold():
            continue
        ticker = _ticker_or_none(record["ticker"])
        if ticker is not None:
            tickers.append(ticker)
    return _ticker_frame(tickers)
