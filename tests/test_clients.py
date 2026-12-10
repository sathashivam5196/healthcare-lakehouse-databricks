"""Client tests run fully offline via httpx.MockTransport."""

import httpx
import pytest

from src.ingestion.clients import (
    CMSClient,
    OpenFDAClient,
    SourceUnavailableError,
    get_json_with_retry,
)
from tests.conftest import adverse_payload, hospital_payload


def _client(handler):
    return httpx.Client(transport=httpx.MockTransport(handler),
                        base_url="https://example.test")


def test_openfda_fetch():
    def handler(request):
        assert "receivedate" in request.url.params.get("sort", "")
        return httpx.Response(200, json={"results": [adverse_payload()]})

    client = OpenFDAClient(http_client=_client(handler), sleep=lambda s: None)
    events = client.fetch_adverse_events(limit=5)
    assert events[0].drug_name == "TESTDRUG"


def test_openfda_404_means_no_new_rows():
    client = OpenFDAClient(
        http_client=_client(lambda r: httpx.Response(404, json={"error": {}})),
        sleep=lambda s: None)
    assert client.fetch_adverse_events(limit=5) == []


def test_retry_then_success_on_500():
    calls = {"n": 0}

    def handler(request):
        calls["n"] += 1
        if calls["n"] < 3:
            return httpx.Response(503, json={})
        return httpx.Response(200, json={"results": [adverse_payload()]})

    sleeps = []
    client = OpenFDAClient(http_client=_client(handler), sleep=sleeps.append)
    assert len(client.fetch_adverse_events(limit=5)) == 1
    assert calls["n"] == 3
    assert sleeps == [0.5, 1.0]  # exponential backoff


def test_persistent_500_raises_after_retries():
    client = OpenFDAClient(
        http_client=_client(lambda r: httpx.Response(500, json={})),
        max_retries=2, sleep=lambda s: None)
    with pytest.raises(SourceUnavailableError):
        client.fetch_adverse_events(limit=5)


def test_cms_403_fails_fast_with_hint():
    client = CMSClient(
        http_client=_client(lambda r: httpx.Response(403, text="denied")),
        sleep=lambda s: None)
    with pytest.raises(SourceUnavailableError, match="403"):
        client.fetch_hospitals(limit=5)


def test_cms_hospitals_parse():
    def handler(request):
        return httpx.Response(200, json={"results": [hospital_payload()],
                                          "count": 1})

    client = CMSClient(http_client=_client(handler), sleep=lambda s: None)
    hospitals = client.fetch_hospitals(limit=5)
    assert hospitals[0].facility_id == "123456"
    assert hospitals[0].overall_rating == 4


def test_get_json_with_retry_rejects_400_without_retry():
    calls = {"n": 0}

    def handler(request):
        calls["n"] += 1
        return httpx.Response(400, json={})

    with pytest.raises(SourceUnavailableError):
        get_json_with_retry(_client(handler), "https://example.test/x",
                            source="test", sleep=lambda s: None)
    assert calls["n"] == 1
