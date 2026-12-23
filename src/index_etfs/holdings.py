"""📊 Extract ticker symbols from index ETFs."""

import os
from collections.abc import Callable, Mapping
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from .catalog import ETFConfig, validate_catalog, validate_count
from .changes import compare_membership
from .funds import ETF_CONFIGS
from .outputs import save_holdings, write_metadata
from .sources import filter_and_clean, load_holdings

type _FeedFailure = tuple[str, str, Exception]


def _fetch_holdings(symbol: str, config: ETFConfig) -> pl.DataFrame:
    """Fetch, clean, and validate holdings for a normalized ETF symbol."""
    df = filter_and_clean(load_holdings(config), config.provider)
    validate_count(symbol, config, len(df))
    return df


def get_etf_holdings(
    symbol: str,
    output_dir: Path | None = None,
) -> pl.DataFrame:
    """Download, clean, save, and return holdings for one configured ETF."""
    symbol_lower = symbol.lower()

    if symbol_lower not in ETF_CONFIGS:
        raise ValueError(
            f"Unknown ETF symbol: {symbol}. "
            f"Valid symbols: {', '.join(ETF_CONFIGS.keys())}"
        )

    df = _fetch_holdings(symbol_lower, ETF_CONFIGS[symbol_lower])
    save_holdings(df, symbol_lower, output_dir)
    return df


def _publish_staged_files(staging_dir: Path, output_dir: Path) -> None:
    """Replace generated outputs from staging, with metadata published last."""
    staged_files = sorted(path for path in staging_dir.rglob("*") if path.is_file())
    staged_metadata = staging_dir / "metadata" / "latest.json"
    if staged_metadata not in staged_files:
        raise ValueError("Staged refresh is missing metadata/latest.json")

    for staged_file in staged_files:
        if staged_file == staged_metadata:
            continue
        destination = output_dir / staged_file.relative_to(staging_dir)
        destination.parent.mkdir(parents=True, exist_ok=True)
        staged_file.replace(destination)

    metadata_destination = output_dir / "metadata" / "latest.json"
    metadata_destination.parent.mkdir(parents=True, exist_ok=True)
    staged_metadata.replace(metadata_destination)


def refresh(
    configs: Mapping[str, ETFConfig],
    output_dir: Path,
    *,
    report_failures: Callable[[list[_FeedFailure]], None] | None = None,
) -> None:
    """Prepare and publish a complete snapshot for the supplied funds."""
    validate_catalog(configs)
    results: dict[str, pl.DataFrame] = {}

    failures: list[_FeedFailure] = []
    for symbol, config in configs.items():
        label = symbol.upper()
        print(f"📥 Fetching and validating {label} ({config.provider})...")
        try:
            df = results[symbol] = _fetch_holdings(symbol, config)
        # Feed failures are aggregated and re-raised before any publication.
        except Exception as error:  # noqa: BLE001
            error.add_note(f"ETF: {label}; provider: {config.provider}")
            failures.append((label, config.provider, error))
            continue
        print(f"  ✅ {label} ready ({len(df)} rows)")

    if failures:
        if report_failures is not None:
            report_failures(failures)
        raise ExceptionGroup("ETF refresh failed; no files published", [e for _, _, e in failures])

    membership_changes = {
        symbol: compare_membership(
            df["Ticker"].to_list(), output_dir / "tickers" / f"{symbol}.txt"
        )
        for symbol, df in results.items()
    }
    details = {
        symbol: {"membership_changes": changes}
        for symbol, changes in membership_changes.items()
    }
    counts = {symbol: len(df) for symbol, df in results.items()}

    output_dir.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output_dir, prefix=".holdings-") as staging:
        staging_dir = Path(staging)
        for symbol, df in results.items():
            save_holdings(df, symbol, staging_dir)
        write_metadata(counts, staging_dir, configs=configs, details=details)
        _publish_staged_files(staging_dir, output_dir)


def _write_failure_summary(failures: list[_FeedFailure]) -> None:
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with Path(summary).open("a", encoding="utf-8") as report:
            report.write("### ETF refresh failed — snapshot not changed\n\n")
            report.write("| ETF | Provider | Failure type |\n| --- | --- | --- |\n")
            report.writelines(
                f"| {label} | {provider} | `{type(error).__name__}` |\n"
                for label, provider, error in failures
            )


def main() -> None:
    """🚀 Download all ETF holdings."""
    refresh(ETF_CONFIGS, Path.cwd(), report_failures=_write_failure_summary)
    print("🎉 All holdings downloaded successfully!")


if __name__ == "__main__":
    main()
