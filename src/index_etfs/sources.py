"""Download and clean holdings data from upstream providers."""

import polars as pl

from .catalog import ETFConfig, Provider
from .providers.amplify import load_amplify_json
from .providers.ark import load_ark_csv
from .providers.capforce import load_capforce_html
from .providers.firsttrust import load_firsttrust_html
from .providers.flexshares import load_flexshares_csv
from .providers.globalx import load_globalx_csv
from .providers.invesco import load_invesco_json
from .providers.ishares import filter_ishares, load_ishares_csv
from .providers.nasdaq import load_nasdaq_json
from .providers.ssga import filter_ssga, load_ssga_excel
from .providers.tema import load_tema_csv
from .providers.vaneck import filter_vaneck, load_vaneck_excel
from .providers.vanguard import load_vanguard_json


def load_holdings(config: ETFConfig) -> pl.DataFrame:
    """Load holdings from the configured provider."""
    loaders = {
        "ssga": load_ssga_excel,
        "vaneck": load_vaneck_excel,
        "ishares": load_ishares_csv,
        "nasdaq": load_nasdaq_json,
        "invesco": load_invesco_json,
        "ark": load_ark_csv,
        "globalx": load_globalx_csv,
        "vanguard": load_vanguard_json,
        "firsttrust": load_firsttrust_html,
        "flexshares": load_flexshares_csv,
        "tema": load_tema_csv,
        "amplify": load_amplify_json,
        "capforce": load_capforce_html,
    }
    try:
        loader = loaders[config.provider]
    except KeyError as exc:
        raise ValueError(f"Unknown provider: {config.provider}") from exc
    return loader(config.url)


def filter_and_clean(df: pl.DataFrame, provider: Provider) -> pl.DataFrame:
    """Filter provider holdings down to sorted, unique ticker symbols."""
    if len(df) == 0:
        return df.select("Ticker") if "Ticker" in df.columns else pl.DataFrame({"Ticker": []})

    if "Ticker" not in df.columns:
        raise ValueError("Holdings data is missing the required 'Ticker' column")
    if df.schema["Ticker"] != pl.String:
        raise ValueError(f"Ticker column must have string dtype, got {df.schema['Ticker']}")

    if provider == "ssga":
        df = filter_ssga(df)
    elif provider == "ishares":
        df = filter_ishares(df)
    elif provider == "vaneck":
        df = filter_vaneck(df)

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
