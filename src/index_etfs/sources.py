"""Download and clean holdings data from upstream providers."""

import polars as pl

from .catalog import ETFConfig, Provider
from .providers import (
    amplify,
    ark,
    capforce,
    firsttrust,
    flexshares,
    globalx,
    invesco,
    ishares,
    nasdaq,
    ssga,
    tema,
    vaneck,
    vanguard,
)
from .providers._common import require_ticker_column

_PROVIDERS = {
    "amplify": amplify,
    "ark": ark,
    "capforce": capforce,
    "firsttrust": firsttrust,
    "flexshares": flexshares,
    "globalx": globalx,
    "invesco": invesco,
    "ishares": ishares,
    "nasdaq": nasdaq,
    "ssga": ssga,
    "tema": tema,
    "vaneck": vaneck,
    "vanguard": vanguard,
}


def load_holdings(config: ETFConfig) -> pl.DataFrame:
    """Load holdings after the configured provider applies its own filters."""
    try:
        provider = _PROVIDERS[config.provider]
    except KeyError as exc:
        raise ValueError(f"Unknown provider: {config.provider}") from exc
    return provider.load(config.url)


def filter_and_clean(df: pl.DataFrame, provider: Provider) -> pl.DataFrame:
    """Filter provider holdings down to sorted, unique ticker symbols."""
    if len(df) == 0:
        return df.select("Ticker") if "Ticker" in df.columns else pl.DataFrame({"Ticker": []})

    require_ticker_column(df)

    cleaned = df.filter(
        pl.col("Ticker").is_not_null()
        & (pl.col("Ticker") != "")
        & (pl.col("Ticker") != "-")
        & ~pl.col("Ticker").str.contains("_", literal=True)
        & ~pl.col("Ticker").str.contains(" ", literal=True)
    ).select("Ticker")
    duplicate_count = len(cleaned) - cleaned["Ticker"].n_unique()
    if duplicate_count > 0:
        print(f"Warning: collapsed {duplicate_count} repeated ticker rows for provider {provider}.")

    return cleaned.unique().sort("Ticker")
