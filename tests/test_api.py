import datetime as dt

import pytest
from fastapi.testclient import TestClient
from pymongo.errors import ServerSelectionTimeoutError

from serving.api.main import app, get_collection

SYNCED = dt.datetime(2026, 11, 28, 6, 30)


def comparison(adoption_signal, growth, label, attention_growth=0.2):
    return {"date": "2026-11-26", "attention_signal": "fork", "adoption_signal": adoption_signal,
            "attention": {"prior_avg": 10.0, "current_avg": 12.0, "growth": attention_growth},
            "adoption": {"prior_avg": 100.0, "current_avg": 100.0 * (1 + growth),
                         "growth": growth},
            "label": label, "insufficient_reason": None}


def doc(eid, name, entity_type, forks, comparisons=(), stars=None):
    signals = {"fork": {"latest": {"avg_14d": forks}}}
    if stars is not None:
        signals["stars_net"] = {"latest": {"avg_14d": stars}}
    return {"_id": eid, "entity_id": eid, "name": name, "entity_type": entity_type,
            "as_of": "2026-11-27", "comparisons": list(comparisons), "label_history": [],
            "signals": signals, "reconciliation": None, "synced_at": SYNCED}


DOCS = [
    doc("vllm", "vLLM", "inference_engine", 48.0, stars=30.0, comparisons=[
        comparison("docker_pulls", -0.12, "no_clear_divergence", 0.0),
        comparison("pypi_downloads", 0.07, "no_clear_divergence", 0.0)]),
    doc("litellm", "LiteLLM", "llm_gateway", 32.0, stars=12.0, comparisons=[
        comparison("docker_pulls", 0.33, "adoption_without_attention", -0.11)]),
    doc("mlc-llm", "MLC LLM", "local_runtime", 3.0),  # attention-only: no comparisons
]


class FakeCollection:
    """find/find_one over a list; ignores projections (the API must cope with extra fields)."""

    def __init__(self, docs):
        self.docs = docs

    def _match(self, query):
        return [d for d in self.docs if all(d.get(k) == v for k, v in query.items())]

    def find(self, query, projection=None):
        return iter(self._match(query))

    def find_one(self, query, projection=None):
        found = self._match(query)
        if not found:
            return None
        return {k: v for k, v in found[0].items() if not (projection or {}).get(k, 1) == 0}


class DownCollection:
    def find(self, *args, **kwargs):
        raise ServerSelectionTimeoutError("no servers")

    find_one = find


@pytest.fixture
def client():
    def use(collection):
        app.dependency_overrides[get_collection] = lambda: collection
        return TestClient(app)  # not a context manager: lifespan (the real Atlas client) is skipped

    yield use
    app.dependency_overrides.clear()


def ids(response):
    return [row["id"] for row in response.json()]


def test_entities_default_sort_is_by_name(client):
    r = client(FakeCollection(DOCS)).get("/entities")
    assert r.status_code == 200
    assert ids(r) == ["litellm", "mlc-llm", "vllm"]
    assert r.headers["cache-control"] == "public, max-age=300"


def test_summary_row_shape(client):
    rows = {row["id"]: row for row in client(FakeCollection(DOCS)).get("/entities").json()}
    vllm = rows["vllm"]
    assert vllm["forks_avg_14d"] == 48.0 and vllm["stars_avg_14d"] == 30.0
    assert vllm["pypi"]["growth"] == 0.07 and vllm["docker"]["label"] == "no_clear_divergence"
    assert rows["litellm"]["pypi"] is None
    assert rows["mlc-llm"]["attention_growth"] is None and rows["mlc-llm"]["docker"] is None


def test_numeric_sort_is_descending_with_missing_values_last(client):
    c = client(FakeCollection(DOCS))
    assert ids(c.get("/entities?sort=docker_growth")) == ["litellm", "vllm", "mlc-llm"]
    assert ids(c.get("/entities?sort=docker_growth&order=asc")) == ["vllm", "litellm", "mlc-llm"]
    assert ids(c.get("/entities?sort=forks_14d")) == ["vllm", "litellm", "mlc-llm"]


def test_filter_by_type(client):
    assert ids(client(FakeCollection(DOCS)).get("/entities?type=llm_gateway")) == ["litellm"]


@pytest.mark.parametrize("query", ["sort=hype_score", "order=sideways", "type=vector_db"])
def test_bad_parameters_are_rejected_with_422(client, query):
    assert client(FakeCollection(DOCS)).get(f"/entities?{query}").status_code == 422


def test_entity_returns_the_full_document_without_mongo_id(client):
    r = client(FakeCollection(DOCS)).get("/entity/vllm")
    assert r.status_code == 200
    body = r.json()
    assert "_id" not in body and body["entity_id"] == "vllm"
    assert body["synced_at"] == "2026-11-28T06:30:00"
    assert len(body["comparisons"]) == 2


def test_unknown_entity_is_404(client):
    r = client(FakeCollection(DOCS)).get("/entity/ray-serve")
    assert r.status_code == 404
    assert "ray-serve" in r.json()["detail"]


def test_health_reports_freshness(client):
    r = client(FakeCollection(DOCS)).get("/health")
    assert r.status_code == 200
    assert r.json() == {"status": "ok", "documents": 3, "as_of": "2026-11-27",
                        "synced_at": "2026-11-28T06:30:00"}
    assert r.headers["cache-control"] == "no-store"


def test_health_is_503_when_empty(client):
    r = client(FakeCollection([])).get("/health")
    assert r.status_code == 503 and r.json()["status"] == "empty"


@pytest.mark.parametrize("path", ["/health", "/entities", "/entity/vllm"])
def test_store_down_gives_a_clean_503(client, path):
    r = client(DownCollection()).get(path)
    assert r.status_code == 503
    assert r.json() == {"detail": "The data store is unavailable. Try again shortly."}
