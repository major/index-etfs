"""ETF configuration and validation."""

import math
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal
from urllib.parse import urlsplit

Provider = Literal[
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
]

MIN_EXPECTED_RATIO = 0.9


@dataclass(frozen=True)
class ETFConfig:
    url: str
    provider: Provider
    expected_count: int
    scope_note: str | None = None
    minimum_count: int | None = None


def validate_catalog(configs: Mapping[str, ETFConfig]) -> None:
    """Validate ETF symbols, providers, expected counts, and source URLs."""
    for symbol, config in configs.items():
        if not isinstance(config, ETFConfig):
            raise ValueError(  # noqa: TRY004  # Catalog validation consistently raises ValueError.
                f"Invalid ETF config for {symbol!r}"
            )

        if not isinstance(symbol, str) or not symbol or not all(
            character.isascii()
            and (character.islower() or character.isdigit() or character in "_-")
            for character in symbol
        ):
            raise ValueError(
                f"Invalid symbol {symbol!r}; names must use lowercase "
                "ASCII letters, digits, underscores, or hyphens"
            )

        if not isinstance(config.provider, str) or config.provider not in {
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
        }:
            raise ValueError(f"Unsupported provider {config.provider!r} for {symbol}")

        if (
            isinstance(config.expected_count, bool)
            or not isinstance(config.expected_count, int)
            or config.expected_count <= 0
        ):
            raise ValueError(
                f"Invalid expected_count for {symbol}: {config.expected_count!r}"
            )

        if config.minimum_count is not None and (
            isinstance(config.minimum_count, bool)
            or not isinstance(config.minimum_count, int)
            or config.minimum_count <= 0
            or config.minimum_count > config.expected_count
        ):
            raise ValueError(
                f"Invalid minimum_count for {symbol}: {config.minimum_count!r}"
            )

        try:
            parsed_url = urlsplit(config.url)
            url_is_valid = parsed_url.scheme in {"http", "https"} and bool(
                parsed_url.hostname
            )
        except (TypeError, ValueError):
            url_is_valid = False
        if not url_is_valid:
            raise ValueError(f"Invalid HTTP(S) URL for {symbol}: {config.url!r}")


def effective_minimum_count(config: ETFConfig) -> int:
    """Return the safety floor for a config, using the 90% default when unset."""
    if config.minimum_count is not None:
        return config.minimum_count
    return math.ceil(config.expected_count * MIN_EXPECTED_RATIO)


def validate_count(symbol: str, config: ETFConfig, count: int) -> None:
    """Fail closed on empty or suspiciously small source data."""
    if count == 0:
        raise ValueError(f"{symbol.upper()} returned zero rows")

    minimum = effective_minimum_count(config)
    if count < minimum:
        raise ValueError(
            f"{symbol.upper()} returned {count} rows; expected at least {minimum}"
        )
