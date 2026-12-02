"""Website tests (D031): the view logic, the server-drawn charts, every page, and the copy lint."""

import datetime as dt
import re
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from pymongo.errors import ServerSelectionTimeoutError

from serving.api.main import get_collection
from serving.web import view
from serving.web.app import app
from serving.web.charts import bars, sparkline
from serving.web.pages import PAGE_CACHE

WEB = Path(__file__).resolve().parents[1] / "serving" / "web"


# ---------- fixtures: documents shaped like the daily sync writes them ----------

def block(vals, start="2026-08-01", missing=()):
    days = [(dt.date.fromisoformat(start) + dt.timedelta(days=i)).isoformat()
            for i in range(len(vals))]
    present = [v for v in vals[-14:] if v is not None]
    return {"latest": {"date": days[-1], "value": vals[-1],
                       "avg_14d": sum(present) / len(present) if present else None},
            "missing_days": list(missing),
            "series": [[d, v] for d, v in zip(days, vals, strict=True)]}


def comparison(signal, label, att_growth=0.1, ad_growth=0.05, reason=None):
    return {"date": "2026-11-27", "attention_signal": "fork", "adoption_signal": signal,
            "attention": {"prior_avg": 10.0, "current_avg": 11.0, "growth": att_growth},
            "adoption": {"prior_avg": 100.0, "current_avg": 105.0, "growth": ad_growth},
            "label": label, "insufficient_reason": reason}


def history(signal, labels, end="2026-11-27"):
    last = dt.date.fromisoformat(end)
    return [{"date": (last - dt.timedelta(days=len(labels) - 1 - i)).isoformat(),
             "adoption_signal": signal, "label": lab} for i, lab in enumerate(labels)]


def doc(eid, name, entity_type, *, pypi=None, docker=None, comps=(), hist=(), tags=None):
    signals = {"fork": block([10 + i % 5 for i in range(118)]),
               "stars_net": block([None] + [20.0] * 28, start="2026-10-30",
                                  missing=["2026-10-30"]),
               "pr_opened": block([3] * 118), "release": block([0, 1] * 59)}
    if pypi:
        signals["pypi_downloads"] = block([1000 + i for i in range(96)], start="2026-08-25")
    if docker:
        signals["docker_pulls"] = block([500.0] * 38 + [None], start="2026-10-21",
                                        missing=["2026-11-18", "2026-11-19"])
    return {"_id": eid, "entity_id": eid, "name": name, "entity_type": entity_type,
            "aliases": [eid], "github_repo": f"org/{eid}",
            "pypi_package": eid if pypi else None, "docker_image": f"org/{eid}" if docker else None,
            "adoption_proxy_notes": f"What {name}'s numbers measure.", "tags": tags,
            "as_of": "2026-11-28", "comparisons": list(comps), "label_history": list(hist),
            "signals": signals,
            "reconciliation": {"date": "2026-11-27", "fork_events_7d": 345,
                               "counter_change_7d": 317, "days_compared_7d": 7,
                               "gap_pct_7d": 0.088},
            "synced_at": dt.datetime(2026, 11, 28, 6, 30)}


DOCS = [
    doc("vllm", "vLLM", "inference_engine", pypi=True, docker=True,
        comps=[comparison("docker_pulls", "no_clear_divergence"),
               comparison("pypi_downloads", "no_clear_divergence")],
        hist=history("pypi_downloads", ["no_clear_divergence"] * 30)),
    doc("kserve", "KServe", "serving_framework", pypi=True,
        comps=[comparison("pypi_downloads", "attention_without_adoption", 0.48, -0.08)],
        hist=history("pypi_downloads", ["no_clear_divergence"] * 27
                     + ["attention_without_adoption"] * 3),
        tags=["docker_controller_image"]),
    doc("mlc-llm", "MLC LLM", "local_runtime"),  # attention only
    doc("litellm", "LiteLLM", "llm_gateway", docker=True,
        comps=[comparison("docker_pulls", "insufficient_data", reason="low_adoption_volume")]),
]


class FakeCollection:
    def __init__(self, docs):
        self.docs = docs

    def find(self, query, projection=None):
        return iter([d for d in self.docs if all(d.get(k) == v for k, v in query.items())])

    def find_one(self, query, projection=None):
        return next(self.find(query), None)


class DownCollection:
    def find(self, *args, **kwargs):
        raise ServerSelectionTimeoutError("no servers")

    find_one = find


@pytest.fixture
def client():
    def use(collection):
        app.dependency_overrides[get_collection] = lambda: collection
        return TestClient(app)

    yield use
    app.dependency_overrides.clear()


def row_html(html, eid):
    return re.search(rf'<a class="prow grid-row" href="/projects/{eid}"[^>]*>', html).group(0)


# ---------- view ----------

@pytest.mark.parametrize("n,expected", [
    (None, "–"), (0, "0"), (0.57, "0.6"), (48.29, "48.3"), (-2.5, "−2.5"), (156.4, "156"),
    (2562.9, "2.6K"), (16382.3, "16K"), (101070.6, "101K"), (3786827.6, "3.79M"),
    (12_000_000, "12M"),
])
def test_compact(n, expected):
    assert view.compact(n) == expected


def test_split_unit():
    assert view.split_unit(101070) == ("101", "K")
    assert view.split_unit(48.3) == ("48.3", "")


def test_growth_rounds_and_signs():
    assert view.growth(0.098) == {"pct": 10, "dir": 1, "text": "+10%"}
    assert view.growth(-0.4088)["text"] == "−41%"
    assert view.growth(-0.004) == {"pct": 0, "dir": 0, "text": "0%"}
    assert view.growth(None) is None


def test_missed_text_groups_consecutive_days():
    assert view.missed_text(["2026-11-17", "2026-11-18", "2026-11-19", "2026-11-07"]) \
        == "7 Nov, 17–19 Nov"
    assert view.missed_text(["2026-10-31", "2026-11-01"]) == "31 Oct – 1 Nov"
    assert view.missed_text([]) == ""


def test_growth14_needs_a_week_of_data_on_each_side():
    assert view.growth14([10.0] * 14 + [15.0] * 14) == pytest.approx(0.5)
    assert view.growth14([None] * 8 + [10.0] * 6 + [15.0] * 14) is None
    assert view.growth14([0.0] * 14 + [5.0] * 14) is None  # no base to grow from


def test_weekly_sums_blocks_ending_on_the_newest_day():
    assert view.weekly([1] * 14, weeks=3) == [0, 7, 7]  # padded at the start
    assert view.weekly([None, 2] * 7, weeks=2) == [6, 8]


def test_held_needs_three_equal_notable_days():
    assert view.held(DOCS[1]) == [("attention_without_adoption", "PyPI")]
    assert view.held(DOCS[0]) == []  # no divergence is never "held"
    short = {"label_history": history("pypi_downloads", ["attention_without_adoption"] * 2)}
    assert view.held(short) == []


def test_held_lines_group_projects_by_label():
    assert view.held_lines(DOCS) == ["Attention without adoption, held 3+ days: KServe (PyPI)"]


def test_badges_combine_tags_and_coverage():
    assert view.badges(DOCS[1]) == [("Docker = controller image", False), ("PyPI only", False)]
    assert view.badges(DOCS[2]) == [("Attention only", False)]
    assert view.badges(DOCS[0]) == []  # both proxies, no tags
    assert view.badges({**DOCS[0], "tags": ["control_archived", "unknown_tag"]}) \
        == [("Control · archived", True)]


def test_chips_prefix_the_proxy_only_when_there_are_two():
    assert [c["prefix"] for c in view.chips(DOCS[0])] == ["PyPI", "Docker"]
    assert view.chips(DOCS[3]) == [{"code": "id", "text": "Too little data", "prefix": None,
                                    "reason": "Under 50 a day for this source"}]


def test_types_follow_display_order_and_survive_new_registry_types():
    assert view.ordered_types()[:2] == ["inference_engine", "local_runtime"]
    assert view.type_names("vector_store") == ("Vector stores", "Vector store")


# ---------- charts ----------

def test_sparkline_draws_line_area_and_end_dot():
    svg = sparkline([float(i) for i in range(90)], "#d9622b")
    assert svg.count("<path") == 2 and "<circle" in svg


def test_sparkline_short_series_sits_at_the_right_edge():
    svg = sparkline([5.0] * 10, "#4f5bd5")
    first_x = float(re.search(r'd="M([\d.]+)', svg).group(1))
    assert first_x > 80  # 10 of 90 days: starts near the right of a 96px chart


def test_sparkline_without_data_is_an_empty_svg():
    assert "<path" not in sparkline([None, None], "#d9622b")


def test_bars_mark_the_latest_week_and_escape_titles():
    svg = bars([1, 2, 3], ["a", "b", "<c>"])
    assert svg.count("<rect") == 3 and svg.count('class="last"') == 1
    assert "&lt;c&gt;" in svg


# ---------- pages ----------

def test_start_page_lists_every_project_behind_the_hero(client):
    r = client(FakeCollection(DOCS)).get("/")
    assert r.status_code == 200
    assert r.headers["cache-control"] == PAGE_CACHE
    html = r.text
    assert 'data-view="start"' in html and 'data-font="serif"' in html
    assert '<main class="wrap" id="list" hidden>' in html
    assert html.count('class="tile"') == 4
    assert "4 tracked so far" in html
    assert "Data through 28 Nov 2026" in html
    assert 'property="og:image" content="https://www.thehalfwave.com/static/card.png"' in html
    assert '<meta name="twitter:card" content="summary_large_image">' in html
    assert all(" hidden" not in row_html(html, d["_id"]) for d in DOCS)


def test_type_link_opens_the_list_filtered_to_that_type(client):
    html = client(FakeCollection(DOCS)).get("/?type=serving_framework").text
    assert 'data-view="list"' in html and 'data-font="mixed"' in html
    assert '<section class="hero" id="hero" hidden>' in html
    assert " hidden" not in row_html(html, "kserve")
    assert " hidden" in row_html(html, "vllm")
    assert "Serving frameworks</h2>" in html
    assert '<a class="back" href="/" data-home>' in html
    assert "Attention without adoption, held 3+ days: KServe (PyPI)" in html


def test_search_and_sort(client):
    c = client(FakeCollection(DOCS))
    html = c.get("/?q=LITE").text
    assert "Results for “LITE”" in html and " hidden" not in row_html(html, "litellm")
    assert " hidden" in row_html(html, "vllm")
    names = re.findall(r'href="/projects/([\w-]+)"', c.get("/?type=all&sort=name").text)
    assert names == ["kserve", "litellm", "mlc-llm", "vllm"]


def test_unknown_type_or_sort_falls_back_to_the_start_screen(client):
    r = client(FakeCollection(DOCS)).get("/?type=nonsense&sort=nonsense")
    assert r.status_code == 200 and 'data-view="start"' in r.text


def test_project_page(client):
    r = client(FakeCollection(DOCS)).get("/projects/vllm")
    assert r.status_code == 200 and r.headers["cache-control"] == PAGE_CACHE
    html = r.text
    assert 'data-font="grotesk"' in html and "<h1>vLLM</h1>" in html
    assert 'id="chart-data"' in html and '"docker"' in html and '"stars"' in html
    assert "One bar per week" in html and "in the week to " in html
    assert "345 forks counted in the 7 days to 27 Nov" in html
    assert "Docker Hub pulls: no data for 18–19 Nov" in html
    assert "https://hub.docker.com/r/org/vllm" in html


def test_attention_only_project_has_no_adoption_chart(client):
    html = client(FakeCollection(DOCS)).get("/projects/mlc-llm").text
    assert 'id="chart-data"' not in html
    assert "publishes no install counts" in html


def test_unknown_project_is_a_404_page(client):
    r = client(FakeCollection(DOCS)).get("/projects/nope")
    assert r.status_code == 404 and r.headers["cache-control"] == "no-store"
    assert "Not tracked" in r.text and "<html" in r.text


@pytest.mark.parametrize("path", ["/", "/projects/vllm"])
def test_store_down_is_a_503_page_never_cached(client, path):
    r = client(DownCollection()).get(path)
    assert r.status_code == 503 and r.headers["cache-control"] == "no-store"
    assert "Data unavailable" in r.text and "Traceback" not in r.text


def test_empty_store_is_a_503_page(client):
    r = client(FakeCollection([])).get("/")
    assert r.status_code == 503 and "No data yet" in r.text


def test_api_still_answers_alongside_the_pages(client):
    r = client(FakeCollection(DOCS)).get("/entities")
    assert r.status_code == 200 and len(r.json()) == 4


def test_collection_opens_on_first_request_when_startup_never_ran(monkeypatch):
    """Vercel may not run the ASGI lifespan; the first request then opens the client."""
    import serving.api.main as api

    monkeypatch.setattr(api, "_connect", lambda: FakeCollection(DOCS))
    monkeypatch.delattr(app.state, "collection", raising=False)
    try:
        assert TestClient(app).get("/").status_code == 200  # no lifespan, no override
        assert isinstance(app.state.collection, FakeCollection)
    finally:
        del app.state.collection


def test_static_files_are_served(client):
    c = client(FakeCollection(DOCS))
    assert c.get("/static/site.css").status_code == 200
    assert c.get("/static/fonts/newsreader.woff2").status_code == 200


# ---------- copy lint ----------

BANNED = re.compile(
    r"\b(quietly|genuinely|actually|truly|simply|just|really|seamless(ly)?|effortless(ly)?|"
    r"robust|powerful|unlock|empower|leverage|delve|landscape|journey|cutting-edge|"
    r"game-changer|deep dive|more than just|isn't just)\b", re.IGNORECASE)
COPY_FILES = [*sorted((WEB / "templates").glob("*.html")), WEB / "view.py", WEB / "pages.py",
              WEB / "static" / "site.js"]


@pytest.mark.parametrize("path", COPY_FILES, ids=lambda p: p.name)
def test_copy_has_no_banned_words(path):
    hits = [m.group(0) for m in BANNED.finditer(path.read_text())]
    assert hits == [], f"{path.name}: {hits}"


@pytest.mark.parametrize("path", COPY_FILES, ids=lambda p: p.name)
def test_copy_has_no_em_dash(path):
    assert "—" not in path.read_text()
