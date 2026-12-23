"""Tests for ticker and metadata files."""

import json
from pathlib import Path

import polars as pl
import pytest

from index_etfs.funds import ETF_CONFIGS
from index_etfs.outputs import save_holdings, write_metadata


def test_save_holdings_writes_ticker_output_without_watchlists(tmp_path: Path) -> None:
    """Saving ticker output creates no TradingView watchlist files."""
    # Arrange
    holdings = pl.DataFrame({"Ticker": ["MSFT", "AAPL"]})

    # Act
    save_holdings(holdings, "spy", tmp_path)

    # Assert
    assert (tmp_path / "tickers" / "spy.txt").read_text() == "MSFT\nAAPL\n"
    assert not (tmp_path / "watchlists").exists()


def test_write_metadata(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Write metadata to the requested path or the current working directory."""
    # Arrange / Act
    write_metadata({"spy": 503}, tmp_path, configs=ETF_CONFIGS)
    monkeypatch.chdir(tmp_path)
    write_metadata({"qqq": 100}, configs=ETF_CONFIGS)

    # Assert
    metadata = json.loads((tmp_path / "metadata" / "latest.json").read_text())
    assert metadata["generated_at"].endswith("Z")
    assert metadata["etfs"]["qqq"]["source_url"] == ETF_CONFIGS["qqq"].url


def test_write_metadata_includes_membership_changes_by_etf_symbol(
    tmp_path: Path,
) -> None:
    """Metadata details are grouped by ETF and describe membership only."""
    # Arrange
    membership_changes = {
        "baseline_available": True,
        "previous_count": 2,
        "added_count": 1,
        "removed_count": 0,
        "added_tickers": ["MSFT"],
        "removed_tickers": [],
    }

    # Act
    write_metadata(
        {"spy": 503},
        tmp_path,
        configs=ETF_CONFIGS,
        details={"spy": {"membership_changes": membership_changes}},
    )

    # Assert
    metadata = json.loads((tmp_path / "metadata" / "latest.json").read_text())
    assert metadata["etfs"]["spy"]["membership_changes"] == membership_changes
    assert "unresolved_count" not in metadata["etfs"]["spy"]


def test_write_metadata_reports_lit_floor_without_changing_expectation(
    tmp_path: Path,
) -> None:
    """LIT metadata publishes its six-row floor while SMH keeps the default floor."""
    # Arrange
    results = {"lit": 6, "smh": 25}

    # Act
    write_metadata(results, tmp_path, configs=ETF_CONFIGS)

    # Assert
    etfs = json.loads((tmp_path / "metadata" / "latest.json").read_text())["etfs"]
    assert etfs["lit"]["count"] == 6
    assert etfs["lit"]["expected_count"] == 7
    assert etfs["lit"]["minimum_count"] == 6
    assert etfs["smh"]["expected_count"] == 25
    assert etfs["smh"]["minimum_count"] == 23


def test_gdx_metadata_labels_the_us_listed_subset(tmp_path: Path) -> None:
    """Keep the GDX partial-coverage label in published metadata."""
    write_metadata({"gdx": 32, "smh": 25}, tmp_path, configs=ETF_CONFIGS)

    etfs = json.loads((tmp_path / "metadata/latest.json").read_text())["etfs"]
    assert etfs["gdx"]["scope_note"] == (
        "US-listed subset; foreign-market-qualified holdings are excluded."
    )
    assert "scope_note" not in etfs["smh"]
