"""Cross-provider dispatch coverage."""

from unittest.mock import patch

import polars as pl
import pytest

from index_etfs import sources
from index_etfs.catalog import ETFConfig


@pytest.mark.parametrize(
    "provider",
    [
        "ssga",
        "ishares",
        "nasdaq",
        "vaneck",
        "invesco",
        "ark",
        "globalx",
        "vanguard",
        "firsttrust",
        "flexshares",
        "tema",
        "amplify",
        "capforce",
    ],
)
def test_load_holdings_dispatches_to_provider_adapter(provider: str) -> None:
    """Use the adapter for each configured provider."""
    config = ETFConfig("https://example.com/holdings", provider, 1)
    expected = pl.DataFrame({"Ticker": ["AAA"]})
    with patch(f"index_etfs.providers.{provider}.load", return_value=expected) as load:
        assert sources.load_holdings(config) is expected
    load.assert_called_once_with(config.url)


def test_load_holdings_rejects_unknown_provider() -> None:
    with pytest.raises(ValueError, match="Unknown provider"):
        sources.load_holdings(ETFConfig("https://example.com/data", "bad", 1))  # type: ignore[arg-type]
