"""Load VanEck workbook holdings and apply VanEck US-listing rules."""

import http.cookiejar
import io
import urllib.request

import polars as pl

from ..http import fetch_bytes
from ._common import FIREFOX_HEADERS


def load_vaneck_excel(url: str) -> pl.DataFrame:
    """Load VanEck workbook stock holdings with trimmed ticker symbols."""
    cookie_jar = http.cookiejar.CookieJar()
    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cookie_jar))
    request = urllib.request.Request(url, headers=FIREFOX_HEADERS)
    workbook = io.BytesIO(fetch_bytes(request, opener=opener))
    df_dict = pl.read_excel(workbook, sheet_id=0, read_options={"header_row": 2})
    df = next(iter(df_dict.values())) if isinstance(df_dict, dict) else df_dict

    required_columns = {"Ticker", "Asset Class"}
    missing_columns = sorted(required_columns - set(df.columns))
    if missing_columns:
        missing = ", ".join(missing_columns)
        raise ValueError(f"VanEck workbook is missing required columns: {missing}")

    return df.filter(pl.col("Asset Class") == "Stock").with_columns(
        pl.col("Ticker").cast(pl.String, strict=False).str.strip_chars()
    )


def filter_vaneck(df: pl.DataFrame) -> pl.DataFrame:
    """Drop foreign-qualified listings and cash markers, warning about excluded rows."""
    ticker = pl.col("Ticker")
    cash_markers = ["--", "-USD CASH-"]
    foreign_qualified = (
        ticker.is_not_null()
        & ticker.str.contains(r"\s")
        & ~ticker.is_in(cash_markers)
    )
    excluded_count = df.filter(foreign_qualified).height
    if excluded_count > 0:
        print(
            f"Warning: excluded {excluded_count} VanEck stock rows outside the "
            "US-listed subset."
        )
    return df.filter(~foreign_qualified & ~ticker.is_in(cash_markers))
