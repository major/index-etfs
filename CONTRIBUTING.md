# Contributing

## Local checks

Use Python 3.15 and `uv`:

```bash
uv sync --locked --all-extras --dev
uv run ruff check .
uv run pytest
```

To run one test file locally, use `uv run pytest --no-cov tests/test_<provider>.py`. CI runs the full suite with coverage. Tests should run offline; patch downloads and use small representative fixtures in `tests/fixtures/`.

## Add or update a fund

1. Find a representative source and check its terms of use. Public access does not grant a redistribution license. Fund holdings are typically proxies for index membership, not official constituent lists.
2. Add the fund to `src/index_etfs/funds.py` using a unique, lowercase, filename-safe symbol and a positive expected count. Use a scope note for partial holdings. The default count floor is 90% rounded up; set a different floor only when the feed's expected variation warrants it.
3. Reuse an adapter only when the source format and filtering rules match. For a new provider, add `src/index_etfs/providers/<provider>.py` with `load(url)`, add its key to `Provider` and `validate_catalog` in `catalog.py`, and register it in `sources.py`. The adapter fetches, parses, and applies source-specific filters; shared cleaning validates, deduplicates, and sorts the ticker column. Do not treat currency or symbol format alone as proof of an equity or a US listing.
4. Put format, filtering, and failure cases in `tests/test_<provider>.py`. Use `tests/test_provider_contracts.py` for dispatch and `tests/test_refresh.py` for staged publication behavior.
5. Run the local checks. Verify ticker and metadata files with `uv run get-holdings` in a separate data refresh; it makes live requests and rewrites both outputs. Keep generated ticker files and matching metadata together in data-only commits.
