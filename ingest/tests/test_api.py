"""HTTP-level behaviour. TestClient is used without `with` (so the DB lifespan does not run),
except in the end-to-end test, which needs a real database."""

import random

import pytest
from conftest import SOURCE, TEST_DATABASE_URL, TOKEN, make_event, requires_db
from fastapi.testclient import TestClient

from eventflow_ingest.api import app, get_settings
from eventflow_ingest.config import Settings

URL = "/v1/events:batch"
AUTH = {"Authorization": f"Bearer {TOKEN}"}


@pytest.fixture
def client():
    app.dependency_overrides[get_settings] = lambda: Settings(agent_tokens={TOKEN: SOURCE})
    yield TestClient(app)
    app.dependency_overrides.clear()


def test_healthz(client):
    assert client.get("/healthz").json() == {"status": "ok"}


def test_missing_token_is_401(client):
    response = client.post(URL, json={"events": [make_event()]})
    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"


def test_wrong_token_is_401(client):
    response = client.post(URL, json={"events": [make_event()]}, headers={"Authorization": "Bearer nope"})
    assert response.status_code == 401


def test_invalid_json_is_400(client):
    response = client.post(URL, content=b"{not json", headers=AUTH)
    assert response.status_code == 400


def test_source_mismatch_is_401(client):
    response = client.post(URL, json={"events": [make_event(source_id="edge-99")]}, headers=AUTH)
    assert response.status_code == 401


def test_oversized_body_is_413(client):
    response = client.post(URL, content=b" " * (5 * 1024 * 1024 + 1), headers=AUTH)
    assert response.status_code == 413


@pytest.mark.parametrize(
    "body",
    [
        b'{"events": [NaN]}',  # Python's json accepts NaN by default; JSON doesn't
        b'{"events": [{"x": 1e400}]}',  # overflows to infinity
        b'{"events": ' + b"[" * 100_000 + b"]" * 100_000 + b"}",  # nested too deeply
        b'{"events": [' + b"9" * 5000 + b"]}",  # integer too long to parse safely
    ],
)
def test_json_that_postgres_cannot_hold_is_400(client, body):
    response = client.post(URL, content=body, headers=AUTH)
    assert response.status_code == 400


class FailingPool:
    def acquire(self):
        raise OSError("connection refused")


def test_storage_failure_is_503_never_200(client, monkeypatch):
    monkeypatch.setattr(app.state, "pool", FailingPool(), raising=False)
    response = client.post(URL, json={"events": [make_event()]}, headers=AUTH)
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "unavailable"


@requires_db
def test_end_to_end_store_then_resend(monkeypatch):
    # Full app with its real lifespan: pool + migrations against the test database.
    monkeypatch.setenv("DATABASE_URL", TEST_DATABASE_URL)
    monkeypatch.setenv("INGEST_AGENT_TOKENS", f"{SOURCE}:{TOKEN}")
    get_settings.cache_clear()
    epoch = str(random.randrange(1, 2**63))  # fresh keys, so no cleanup is needed
    bad = make_event(spool_epoch=epoch, seq=2)
    bad["payload"]["confidence"] = 9
    body = {"events": [make_event(spool_epoch=epoch, seq=1), bad]}
    try:
        with TestClient(app) as live:
            first = live.post(URL, json=body, headers=AUTH)
            second = live.post(URL, json=body, headers=AUTH)
    finally:
        get_settings.cache_clear()

    assert first.status_code == second.status_code == 200
    assert [r["status"] for r in first.json()["results"]] == ["stored", "rejected"]
    assert [r["status"] for r in second.json()["results"]] == ["duplicate", "rejected"]
