"""Shared HTTP helpers for provider loaders that read plain URLs."""

import io
import urllib.request

from ..http import fetch_bytes

FIREFOX_HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64; rv:140.0) Gecko/20100101 Firefox/140.0",
    "Accept": "*/*",
    "Accept-Language": "en-US,en;q=0.5",
}


def read_url(url: str) -> io.BytesIO:
    """Read a URL with browser-ish headers."""
    request = urllib.request.Request(url, headers=FIREFOX_HEADERS)
    return io.BytesIO(fetch_bytes(request))
