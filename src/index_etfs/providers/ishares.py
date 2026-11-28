"""Load iShares CSV holdings and apply iShares cleanup rules."""

import polars as pl

from ._common import read_url


def load_ishares_csv(url: str) -> pl.DataFrame:
    """Load iShares CSV format holdings data."""
    df = pl.read_csv(
        read_url(url),
        skip_rows=9,
        infer_schema=False,
        truncate_ragged_lines=True,
    )
    required_columns = {"Ticker", "Name", "Market Currency"}
    missing_columns = sorted(required_columns - set(df.columns))
    if missing_columns:
        missing = ", ".join(missing_columns)
        raise ValueError(f"iShares CSV is missing required columns: {missing}")

    weight_column = "Weight (%)" if "Weight (%)" in df.columns else "Market Weight"
    if weight_column not in df.columns:
        raise ValueError(
            "iShares CSV is missing required weight column: Weight (%) or Market Weight"
        )

    return df.select(
        "Ticker",
        "Name",
        pl.col(weight_column).cast(pl.Float64, strict=False).alias("Weight"),
        "Market Currency",
    )


def filter_ishares(df: pl.DataFrame) -> pl.DataFrame:
    """Keep USD-denominated rows with a real ticker, dropping placeholder rows."""
    return df.filter((pl.col("Market Currency") == "USD") & (pl.col("Ticker") != "-"))
