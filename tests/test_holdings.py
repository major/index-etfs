"""Tests for the single-ETF API and full holdings refresh."""

import json
from pathlib import Path
from unittest.mock import MagicMock

import polars as pl
import pytest

from index_etfs import holdings
from index_etfs.catalog import ETFConfig
from index_etfs.funds import ETF_CONFIGS
from index_etfs.holdings import get_etf_holdings


def test_get_etf_holdings_uses_only_provider_and_writes_tickers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fetching one ETF calls its provider and writes only a ticker file."""
    # Arrange
    provider_data = pl.DataFrame({"Ticker": [f"TICK{i:03}" for i in range(90)]})
    load = MagicMock(return_value=provider_data)
    monkeypatch.setattr(holdings, "load_holdings", load)

    # Act
    result = get_etf_holdings("QQQ", tmp_path)

    # Assert
    load.assert_called_once_with(ETF_CONFIGS["qqq"])
    assert result.height == 90
    assert (tmp_path / "tickers" / "qqq.txt").read_text().startswith("TICK000\n")
    assert not (tmp_path / "watchlists").exists()


def test_get_etf_holdings_rejects_unknown_symbol() -> None:
    with pytest.raises(ValueError, match="Unknown ETF symbol"):
        get_etf_holdings("INVALID")


def test_refresh_fetches_each_etf_and_publishes_membership_diagnostics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The full refresh fetches providers and records only membership diagnostics."""
    configs = {
        "alpha": ETFConfig("https://example.com/alpha", "nasdaq", 2),
        "beta": ETFConfig("https://example.com/beta", "nasdaq", 2),
    }
    # Arrange
    events: list[str] = []

    def load(config: ETFConfig) -> pl.DataFrame:
        """Return mocked source data for one configured ETF provider."""
        events.append(f"fetch:{config.url.rsplit('/', 1)[-1]}")
        tickers = (
            ["AAPL", "AAA"]
            if config.url.endswith("alpha")
            else ["AAPL", "BBB"]
        )
        return pl.DataFrame({"Ticker": tickers})

    monkeypatch.setattr(holdings, "load_holdings", load)

    # Act
    holdings.refresh(configs, tmp_path)

    # Assert
    assert events == ["fetch:alpha", "fetch:beta"]
    assert (tmp_path / "tickers" / "alpha.txt").read_text() == "AAA\nAAPL\n"
    assert (tmp_path / "tickers" / "beta.txt").read_text() == "AAPL\nBBB\n"
    assert not (tmp_path / "watchlists").exists()
    metadata = json.loads((tmp_path / "metadata" / "latest.json").read_text())
    assert metadata["etfs"]["alpha"]["count"] == 2
    assert (
        metadata["etfs"]["alpha"]["membership_changes"]["baseline_available"]
        is False
    )
    assert set(metadata["etfs"]["alpha"]) == {
        "count",
        "expected_count",
        "minimum_count",
        "source",
        "source_url",
        "membership_changes",
    }
