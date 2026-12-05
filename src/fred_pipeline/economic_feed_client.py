"""FRED client with errors safe for the economic feed's persistent audit."""

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from fred_pipeline.sources.fred import FredAPIError, FredClient


class EconomicFeedClientError(FredAPIError):
    """An observation failure containing only a fixed category and safe metadata."""


@contextmanager
def _audit_safe_error(stage: str) -> Iterator[None]:
    try:
        yield
    except Exception as error:
        status = error.status_code if isinstance(error, FredAPIError) else None
        if type(status) is int and 100 <= status <= 599:
            detail = f"HTTP {status}"
        else:
            status = None
            detail = type(error).__name__
        raise EconomicFeedClientError(
            f"FRED {stage} failed ({detail})", status
        ) from None


class EconomicFeedFredClient(FredClient):
    """Keep raw exceptions within the provider's retry and vintage recovery logic."""

    def get_observations(self, series_id: str, **kwargs: Any) -> dict[str, Any]:
        with _audit_safe_error("observation retrieval"):
            return super().get_observations(series_id, **kwargs)

    def get_observations_all_vintages(
        self, series_id: str, **kwargs: Any
    ) -> dict[str, Any]:
        with _audit_safe_error("observation retrieval"):
            return super().get_observations_all_vintages(series_id, **kwargs)

    def normalize(
        self, series_id: str, payload: dict[str, Any], **kwargs: Any
    ) -> list[dict[str, Any]]:
        with _audit_safe_error("observation normalization"):
            return super().normalize(series_id, payload, **kwargs)
