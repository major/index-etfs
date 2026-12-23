# AGENTS.md - index-etfs

> Keep this short. Update it when commands, layout, providers, or generated outputs change.

## Project

Downloads public ETF/index holdings and writes ticker lists for humans.

- Python 3.15, `uv`, Polars
- CLI: `uv run get-holdings`
- Main code: `src/index_etfs/holdings.py`
- Tests: `tests/test_holdings.py`, `tests/test_catalog.py`, `tests/test_provider_contracts.py`, `tests/test_vaneck.py`, `tests/test_ssga_sectors.py`, and provider tests including `test_{amplify,ark,capforce,firsttrust,globalx,invesco,vanguard}.py` and `test_specialty_csv.py` (FlexShares and Tema); fixtures in `tests/fixtures/`.

## Progressive discovery

Do not read the whole repo first. Start here:

1. **User-facing shape**: `README.md` for outputs and install/run commands.
2. **Config/flow**:
   - `src/index_etfs/funds.py`: `ETF_CONFIGS`, expected counts, and exclusions.
   - `src/index_etfs/catalog.py`: config type and validation.
   - `src/index_etfs/sources.py`: provider dispatch and common cleaning.
   - Provider modules: `src/index_etfs/providers/` (downloads, parsing, provider-specific filters, including CapForce).
   - `src/index_etfs/outputs.py`: ticker and metadata writers.
   - `src/index_etfs/holdings.py`: public API and CLI orchestration.
3. **Tests for behavior**: `tests/test_holdings.py`.
4. **CI/update behavior** only if needed: `.github/workflows/ci.yml`, `.github/workflows/data-refresh.yml`.
5. **Generated data** only when changing data output: `tickers/*.txt` and `metadata/*.json`.

## Layout

```text
src/index_etfs/funds.py      immutable fund inventory and scope notes
src/index_etfs/catalog.py    ETF config type and count validation
src/index_etfs/sources.py    provider dispatch and common cleaning
src/index_etfs/providers/    provider downloads, parsing, and provider-specific filters
src/index_etfs/http.py       bounded retries for safe, read-only HTTP requests
src/index_etfs/changes.py    membership diagnostics against published ticker snapshots
src/index_etfs/outputs.py    ticker and metadata writers
src/index_etfs/holdings.py   public API and CLI entry point
tests/test_holdings.py       mocked unit tests; no network required
tickers/*.txt                plain ticker outputs, one ticker per line
metadata/*.json              latest counts/timestamps; `etfs` keyed by ETF symbol
.github/workflows/ci.yml     lint + tests on PR/push
.github/workflows/data-refresh.yml   scheduled/manual data refresh and commit
.github/workflows/snapshot-freshness.yml  alerts on stale published metadata
```

## Commands

```bash
uv sync --locked --all-extras --dev
uv run ruff check .
uv run pytest
uv run get-holdings          # networked; rewrites ticker files
```

## Conventions

- Keep the full refresh small: fetch -> parse -> filter unique tickers -> validate -> stage -> publish metadata last.
- Prefer `pathlib.Path`, stdlib HTTP, and Polars already used here.
- Do not add providers or dependencies unless the requested ETF needs them.
- Tests should mock network/provider reads; avoid live HTTP in unit tests.
- The catalog supports 64 feeds from 13 providers; market-group exclusions are in `funds.py`.
- SSGA cleanup excludes names ending in a futures month code and two-digit contract year, and names starting with "CONTRA " (contingent value rights with made-up tickers, e.g. 2602335D for Hologic); this is not exhaustive equity classification.
- VanEck workbooks use a cookie-enabled download, a third-row header, and an `Asset Class` stock filter. GDX outputs only the US-listed subset, documented by `scope_note` in metadata.
- `tests/test_membership.py` covers change diagnostics; `tests/test_scale.py` runs 15 overlapping synthetic configurations offline.
- Output files are sorted and newline-terminated.
- Full refresh staging protects existing files from preparation failures, not crashes or replacement failures. Tests in `tests/test_refresh.py` cover this boundary.

## Git hygiene

- Code-only change: update tests, do not refresh generated ticker files unless behavior affects them.
- Data refresh: commit `tickers/*.txt` with matching `metadata/*.json`.
- Do not commit `.venv/`, caches, coverage files, or temporary downloads.
