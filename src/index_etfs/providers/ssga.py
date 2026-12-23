"""Load SSGA Excel holdings and apply SSGA cleanup rules."""

import polars as pl

from ._common import read_url, require_ticker_column


def load(url: str) -> pl.DataFrame:
    """Load SSGA Excel holdings, excluding futures, rights and non-USD rows."""
    df_dict = pl.read_excel(read_url(url), sheet_id=0, read_options={"header_row": 4})
    df = next(iter(df_dict.values())) if isinstance(df_dict, dict) else df_dict
    if df.is_empty():
        return df

    require_ticker_column(df)
    if "Name" in df.columns:
        name = pl.col("Name").cast(pl.String, strict=False).str.strip_chars().str.to_uppercase()
        # SSGA labels futures with a trailing month code and two-digit delivery year.
        futures_contract = name.str.contains(
            r"(?:JAN|FEB|MAR|APR|MAY|JUN|JUL|AUG|SEP|OCT|NOV|DEC)\d{2}$"
        ).fill_null(False)
        # 🧾 SSGA labels contingent value rights with a "CONTRA " name prefix and a made-up ticker.
        contra_cvr = name.str.starts_with("CONTRA ").fill_null(False)
        df = df.filter(~(futures_contract | contra_cvr))
    return df.filter((pl.col("Local Currency") == "USD") & (pl.col("Ticker") != "-"))
