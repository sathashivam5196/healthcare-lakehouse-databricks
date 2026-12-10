"""API clients for openFDA and CMS Provider Data, with exponential-backoff retries.

Design notes
------------
* ``httpx`` is used everywhere; a client can be injected (tests use
  ``httpx.MockTransport`` -- no network in unit tests).
* Retries apply to transport errors, HTTP 429 and 5xx only. Other 4xx
  (incl. CMS ``403`` from Akamai bot-filtering on some networks) fail fast
  with a descriptive :class:`SourceUnavailableError` so the daily brief can
  flag a degraded source instead of silently publishing stale hospitals.
* openFDA returns HTTP 404 with an error body when a search matches nothing;
  that is treated as "no new rows", not a failure.
"""

from __future__ import annotations

import csv
import io
import logging
import time
from collections.abc import Callable
from datetime import date
from typing import Any

import httpx

from src.ingestion.schemas import (
    AdverseEventRaw,
    EnforcementRaw,
    HospitalRaw,
)

logger = logging.getLogger(__name__)

OPENFDA_EVENT_URL = "https://api.fda.gov/drug/event.json"
OPENFDA_ENFORCEMENT_URL = "https://api.fda.gov/drug/enforcement.json"
CMS_DATASTORE_URL = (
    "https://data.cms.gov/provider-data/api/1/datastore/query/{dataset_id}/0"
)
USER_AGENT = "healthcare-lakehouse-databricks/0.1 (+zero-PHI public-data pipeline)"


class SourceUnavailableError(RuntimeError):
    """A source could not be fetched (after retries). Carries HTTP status if any."""

    def __init__(self, source: str, message: str, status: int | None = None):
        super().__init__(f"{source}: {message}")
        self.source = source
        self.status = status


def get_json_with_retry(
    client: httpx.Client,
    url: str,
    params: dict[str, Any] | None = None,
    *,
    source: str = "http",
    max_retries: int = 4,
    backoff_base_seconds: float = 0.5,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """GET JSON with exponential backoff (0.5s, 1s, 2s, 4s...)."""
    last_error: Exception | None = None
    for attempt in range(max_retries + 1):
        try:
            response = client.get(url, params=params)
        except httpx.HTTPError as exc:  # transport error -> retry
            last_error = exc
            if attempt >= max_retries:
                raise SourceUnavailableError(source, f"transport error: {exc}") from exc
            sleep(backoff_base_seconds * (2**attempt))
            continue
        if response.status_code == 404 and source.startswith("openfda"):
            return {}  # openFDA "no matches" convention
        if response.status_code in (429, 500, 502, 503, 504):
            if attempt >= max_retries:
                raise SourceUnavailableError(
                    source, f"HTTP {response.status_code} after retries",
                    status=response.status_code,
                )
            sleep(backoff_base_seconds * (2**attempt))
            continue
        if response.status_code >= 400:
            hint = ""
            if response.status_code == 403 and "cms" in source:
                hint = (
                    " (data.cms.gov Akamai bot-filter frequently 403s datacenter/"
                    "VPN egress IPs; retry from a normal network or set "
                    "CMS_HOSPITAL_CSV_URL to the dataset CSV download.)"
                )
            raise SourceUnavailableError(
                source, f"HTTP {response.status_code}{hint}", status=response.status_code
            )
        return response.json()
    raise SourceUnavailableError(source, f"exhausted retries: {last_error}")  # pragma: no cover


def _client(timeout: float, injected: httpx.Client | None) -> httpx.Client:
    return injected or httpx.Client(
        timeout=timeout, headers={"User-Agent": USER_AGENT, "Accept": "application/json"}
    )


class OpenFDAClient:
    """Daily incremental pulls from api.fda.gov (adverse events + recalls)."""

    def __init__(
        self,
        api_key: str = "",
        timeout: float = 60.0,
        max_retries: int = 4,
        http_client: httpx.Client | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.api_key = api_key
        self.timeout = timeout
        self.max_retries = max_retries
        self.sleep = sleep
        self._owns_client = http_client is None
        self._client = _client(timeout, http_client)

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def _params(self, extra: dict[str, Any]) -> dict[str, Any]:
        params = {k: v for k, v in extra.items() if v is not None}
        if self.api_key:
            params["api_key"] = self.api_key
        return params

    def fetch_adverse_events(
        self, limit: int = 500, since: date | None = None
    ) -> list[AdverseEventRaw]:
        """Recent adverse events, optionally ``receivedate >= since`` (watermark)."""
        params: dict[str, Any] = {"limit": limit, "sort": "receivedate:desc"}
        if since is not None:
            params["search"] = f"receivedate:[{since.strftime('%Y%m%d')} TO 99991231]"
        data = get_json_with_retry(
            self._client, OPENFDA_EVENT_URL, self._params(params),
            source="openfda_adverse_events", max_retries=self.max_retries, sleep=self.sleep,
        )
        return [AdverseEventRaw.model_validate(r) for r in data.get("results", [])]

    def fetch_enforcements(
        self, limit: int = 500, since: date | None = None
    ) -> list[EnforcementRaw]:
        """Recent enforcement/recall reports, optionally ``report_date >= since``."""
        params: dict[str, Any] = {"limit": limit, "sort": "report_date:desc"}
        if since is not None:
            params["search"] = f"report_date:[{since.strftime('%Y%m%d')} TO 99991231]"
        data = get_json_with_retry(
            self._client, OPENFDA_ENFORCEMENT_URL, self._params(params),
            source="openfda_enforcements", max_retries=self.max_retries, sleep=self.sleep,
        )
        return [EnforcementRaw.model_validate(r) for r in data.get("results", [])]


class CMSClient:
    """CMS Provider Data Catalog -- Hospital General Information.

    Primary path: datastore query API
    ``GET /provider-data/api/1/datastore/query/{dataset_id}/0?limit=&offset=``
    returning ``{"results": [...], "count": N}``.
    Fallback path: if ``CMS_HOSPITAL_CSV_URL`` is set, download the dataset
    CSV (same publisher, same fields) and take the first ``limit`` rows.
    """

    def __init__(
        self,
        dataset_id: str = "e9ca9364-c91a-4a83-9e4b-081d0fb1c97f",
        csv_url: str = "",
        timeout: float = 60.0,
        max_retries: int = 4,
        http_client: httpx.Client | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.dataset_id = dataset_id
        self.csv_url = csv_url
        self.max_retries = max_retries
        self.sleep = sleep
        self._owns_client = http_client is None
        self._client = _client(timeout, http_client)

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def fetch_hospitals(self, limit: int = 500) -> list[HospitalRaw]:
        if self.csv_url:
            return self._fetch_hospitals_csv(limit)
        url = CMS_DATASTORE_URL.format(dataset_id=self.dataset_id)
        data = get_json_with_retry(
            self._client, url, {"limit": limit, "offset": 0},
            source="cms_hospitals", max_retries=self.max_retries, sleep=self.sleep,
        )
        rows = data.get("results") or data.get("data") or []
        return [HospitalRaw.model_validate(r) for r in rows][:limit]

    def _fetch_hospitals_csv(self, limit: int) -> list[HospitalRaw]:
        last_error: Exception | None = None
        for attempt in range(self.max_retries + 1):
            try:
                response = self._client.get(self.csv_url)
            except httpx.HTTPError as exc:
                last_error = exc
                if attempt >= self.max_retries:
                    break
                self.sleep(0.5 * (2**attempt))
                continue
            if response.status_code >= 400:
                raise SourceUnavailableError(
                    "cms_hospitals", f"CSV HTTP {response.status_code}",
                    status=response.status_code,
                )
            rows = list(csv.DictReader(io.StringIO(response.text)))
            return [HospitalRaw.model_validate(r) for r in rows[:limit]]
        raise SourceUnavailableError(
            "cms_hospitals", f"CSV transport error: {last_error}"
        )
