"""Tests for the fund inventory and ETF catalog validation."""

import pytest

from index_etfs import holdings
from index_etfs.catalog import ETFConfig, validate_catalog, validate_count
from index_etfs.funds import ETF_CONFIGS


def test_validate_catalog_accepts_current_configuration() -> None:
    """The runtime catalog and safe punctuation satisfy output contracts."""
    validate_catalog(ETF_CONFIGS)
    validate_catalog(
        {
            "safe_name-1": ETFConfig(
                "https://example.com/data", "ssga", 1
            )
        }
    )


@pytest.mark.parametrize(
    "symbol",
    ["smh", "gdx"],
)
def test_validate_catalog_accepts_vaneck_configs(symbol: str) -> None:
    """Accept valid VanEck provider configs."""
    # Arrange
    config = ETFConfig("https://example.com/data", "vaneck", 1)

    # Act
    result = validate_catalog({symbol: config})

    # Assert
    assert result is None


@pytest.mark.parametrize(
    "provider",
    ["unsupported", ""],
)
def test_validate_catalog_rejects_unsupported_provider(provider: str) -> None:
    """Only providers with a loader should be accepted."""
    config = ETFConfig("https://example.com/data", provider, 1)  # type: ignore[arg-type]

    with pytest.raises(ValueError, match="provider"):
        validate_catalog({"safe": config})


@pytest.mark.parametrize("expected_count", [0, -1, True, 1.5])
def test_validate_catalog_rejects_invalid_expected_count(expected_count: object) -> None:
    """Expected row counts must be positive integers, not booleans."""
    config = ETFConfig(
        "https://example.com/data", "ssga", expected_count  # type: ignore[arg-type]
    )

    with pytest.raises(ValueError, match="expected_count"):
        validate_catalog({"safe": config})


@pytest.mark.parametrize(
    ("minimum_count", "valid"),
    [
        (None, True),
        (7, True),
        (0, False),
        (-1, False),
        (True, False),
        (1.5, False),
        (8, False),
    ],
)
def test_validate_catalog_minimum_count_bounds(
    minimum_count: float | bool | None, valid: bool
) -> None:
    """Accept None or a positive integer not above expected_count; reject the rest."""
    # Arrange
    config = ETFConfig(
        "https://example.com/data",
        "globalx",
        7,
        minimum_count=minimum_count,  # type: ignore[arg-type]
    )

    # Act / Assert
    if valid:
        validate_catalog({"safe": config})
    else:
        with pytest.raises(ValueError, match="minimum_count"):
            validate_catalog({"safe": config})


@pytest.mark.parametrize(
    "url",
    ["", "ftp://example.com/data", "https:///data", "not-a-url"],
)
def test_validate_catalog_rejects_invalid_url(url: str) -> None:
    """Source URLs must use HTTP or HTTPS and include a host."""
    config = ETFConfig(url, "ssga", 1)

    with pytest.raises(ValueError, match="URL"):
        validate_catalog({"safe": config})


@pytest.mark.parametrize(
    "symbol",
    [
        "",
        "../escape",
        "UPPER",
        "has space",
        "é",
    ],
)
def test_validate_catalog_rejects_unsafe_symbols(symbol: str) -> None:
    """Catalog symbols must be safe ticker filename components."""
    config = ETFConfig("https://example.com/data", "ssga", 1)

    with pytest.raises(ValueError, match="name"):
        validate_catalog({symbol: config})


def test_main_rejects_invalid_catalog_before_fetching_or_writing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Main must validate the catalog before any fetch or output operation."""
    configs = dict(ETF_CONFIGS)
    config = configs["spy"]
    configs["spy"] = ETFConfig(
        config.url,
        "unsupported",
        config.expected_count,
    )  # type: ignore[arg-type]
    monkeypatch.setattr(holdings, "ETF_CONFIGS", frozendict(configs))
    monkeypatch.setattr(
        holdings,
        "load_holdings",
        lambda *_args: pytest.fail("fetch called"),
    )
    monkeypatch.setattr(
        holdings, "write_metadata", lambda *_args: pytest.fail("write called")
    )

    with pytest.raises(ValueError, match="provider"):
        holdings.main()


def test_etf_config_registry_keys_preserve_order() -> None:
    """Keep configured ETF symbols and their iteration order stable."""
    assert list(ETF_CONFIGS) == [
        "spy",
        "mdy",
        "spsm",
        "qqq",
        "iwm",
        "smh",
        "gdx",
        "xlb",
        "xlc",
        "xle",
        "xlf",
        "xli",
        "xlk",
        "xlp",
        "xlre",
        "xlu",
        "xlv",
        "xly",
        "xme",
        "xop",
        "kre",
        "kbe",
        "xrt",
        "xtl",
        "gdxj",
        "moo",
        "nlr",
        "oih",
        "crak",
        "espo",
        "soxx",
        "igv",
        "ibb",
        "ihi",
        "ihe",
        "ihf",
        "ita",
        "iyt",
        "iai",
        "aiq",
        "bug",
        "copx",
        "ura",
        "sil",
        "mlpx",
        "lit",
        "pave",
        "igpt",
        "tan",
        "kbwb",
        "pej",
        "pbj",
        "sphq",
        "sphb",
        "splv",
        "arkg",
        "arkf",
        "cibr",
        "grid",
        "gunr",
        "volt",
        "vnq",
        "blok",
        "ffty",
    ]


@pytest.mark.parametrize(
    ("symbol", "expected"),
    [
        (
            "spy",
            ETFConfig(
                url="https://www.ssga.com/us/en/individual/library-content/products/fund-data/etfs/us/holdings-daily-us-en-spy.xlsx",
                provider="ssga",
                expected_count=503,
            ),
        ),
        (
            "qqq",
            ETFConfig(
                url="https://api.nasdaq.com/api/quote/list-type/nasdaq100",
                provider="nasdaq",
                expected_count=100,
            ),
        ),
        (
            "smh",
            ETFConfig(
                url="https://www.vaneck.com/us/en/investments/semiconductor-etf-smh/downloads/holdings/",
                provider="vaneck",
                expected_count=25,
            ),
        ),
        (
            "gdx",
            ETFConfig(
                url="https://www.vaneck.com/us/en/investments/gold-miners-etf-gdx/downloads/holdings/",
                provider="vaneck",
                expected_count=32,
                scope_note="US-listed subset; foreign-market-qualified holdings are excluded.",
            ),
        ),
    ],
)
def test_etf_config_registry_lookup(symbol: str, expected: ETFConfig) -> None:
    """Keep representative ETF configuration lookups unchanged."""
    assert ETF_CONFIGS[symbol] == expected


@pytest.mark.parametrize(
    ("symbol", "expected_count"),
    [
        ("xlb", 24),
        ("xlc", 22),
        ("xle", 21),
        ("xlf", 76),
        ("xli", 83),
        ("xlk", 75),
        ("xlp", 35),
        ("xlre", 30),
        ("xlu", 31),
        ("xlv", 61),
        ("xly", 47),
    ],
)
def test_spdr_sector_etf_config(symbol: str, expected_count: int) -> None:
    """Configure each SPDR sector ETF with its official source and count."""
    # Arrange
    expected = ETFConfig(
        url=(
            "https://www.ssga.com/us/en/individual/library-content/products/"
            f"fund-data/etfs/us/holdings-daily-us-en-{symbol}.xlsx"
        ),
        provider="ssga",
        expected_count=expected_count,
    )

    # Act
    actual = ETF_CONFIGS[symbol]

    # Assert
    assert actual == expected


@pytest.mark.parametrize("operation", ["assignment", "deletion"])
def test_etf_config_registry_rejects_mutation(operation: str) -> None:
    """Reject item assignment and deletion on the ETF configuration registry."""
    with pytest.raises(TypeError):
        if operation == "assignment":
            ETF_CONFIGS["spy"] = ETF_CONFIGS["mdy"]
        else:
            del ETF_CONFIGS["spy"]


def test_validate_count_rejects_empty_and_tiny_results() -> None:
    with pytest.raises(ValueError, match="zero rows"):
        validate_count("spy", ETF_CONFIGS["spy"], 0)
    with pytest.raises(ValueError, match="expected at least"):
        validate_count("iwm", ETF_CONFIGS["iwm"], 1799)
    validate_count("iwm", ETF_CONFIGS["iwm"], 1800)


def test_validate_count_uses_explicit_floor_for_volatile_small_subset() -> None:
    """LIT accepts its explicit floor of six and fails closed below it."""
    # Arrange
    lit_actual_count = 6

    # Act / Assert
    config = ETF_CONFIGS["lit"]
    validate_count("lit", config, lit_actual_count)
    with pytest.raises(ValueError, match="expected at least 6"):
        validate_count("lit", config, 5)
    with pytest.raises(ValueError, match="zero rows"):
        validate_count("lit", config, 0)


@pytest.mark.parametrize(("symbol", "minimum"), [("smh", 23), ("gdx", 29), ("xme", 31)])
def test_validate_count_default_minimum_boundary(symbol: str, minimum: int) -> None:
    """Accept the 90% count threshold and reject the count immediately below."""
    # Arrange
    below_minimum = minimum - 1

    # Act / Assert
    config = ETF_CONFIGS[symbol]
    with pytest.raises(ValueError, match=f"expected at least {minimum}"):
        validate_count(symbol, config, below_minimum)
    assert validate_count(symbol, config, minimum) is None
