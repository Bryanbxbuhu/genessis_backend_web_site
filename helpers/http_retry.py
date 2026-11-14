"""Bounded-retry HTTPS GET for public source APIs (Open-Meteo, GDELT)."""

from __future__ import annotations

import time
import urllib.error
import urllib.request

from helpers.tls import verified_ssl_context

# Rate limits and server-side failures are worth retrying; other statuses
# (bad request, not found, forbidden) will not change on a second attempt.
RETRYABLE_HTTP_STATUS = frozenset({429, 500, 502, 503, 504})


def fetch_text_with_retry(
    url: str,
    *,
    timeout: float,
    label: str,
    attempts: int = 3,
    backoff_seconds: float = 2.0,
) -> str:
    """GET ``url`` and return the decoded body, retrying transient failures.

    Retries rate limits, server errors, timeouts, and connection errors,
    waiting ``backoff_seconds * attempt`` between tries. Non-retryable HTTP
    errors and the final failure propagate to the caller unchanged.
    """
    if not url.startswith("https://"):
        raise ValueError("fetch_text_with_retry only fetches https:// URLs")

    attempts = max(1, attempts)
    for attempt in range(1, attempts + 1):
        try:
            with urllib.request.urlopen(  # nosec B310 - scheme checked above
                url,
                timeout=timeout,
                context=verified_ssl_context(),
            ) as response:
                return response.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            if exc.code not in RETRYABLE_HTTP_STATUS or attempt == attempts:
                raise
            reason = f"HTTP {exc.code}"
        except OSError as exc:  # URLError, timeouts, TLS and connection errors
            if attempt == attempts:
                raise
            reason = str(getattr(exc, "reason", None) or exc)

        delay = backoff_seconds * attempt
        print(f"   WARN {label} attempt {attempt}/{attempts} failed ({reason}); retrying in {delay:g}s")
        time.sleep(delay)

    raise AssertionError("unreachable")  # the final attempt returns or raises
