"""The website's pages, served by the same FastAPI app as the API (D031).

  GET /                    start screen; ?type= opens a list, ?sort= orders it, ?q= searches
  GET /projects/{id}       one project

Pages are rendered on the server from the serving documents, so every number is in the HTML;
static/site.js adds the wave, the start-to-list transition, live filtering and the chart.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import os
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from pymongo.errors import PyMongoError

from serving.api.main import EntitiesCollection
from serving.web import view
from serving.web.charts import bars, sparkline

HERE = Path(__file__).parent
STATIC_DIR = HERE / "static"
ATTENTION, ADOPTION = "#d9622b", "#4f5bd5"
# Same for every visitor and the data changes once a day: browsers keep a page 5 minutes,
# Vercel's CDN an hour, then serves the old copy while it refetches, or for a week if the
# store is down. Vercel strips s-maxage and stale-* before the header reaches the browser.
PAGE_CACHE = ("public, max-age=300, s-maxage=3600, stale-while-revalidate=86400, "
              "stale-if-error=604800")
SORTS = {"stars": "Stars / day", "forks": "Fork growth", "name": "Name"}
LIST_FIELDS = {
    "name": 1, "entity_type": 1, "github_repo": 1, "pypi_package": 1, "docker_image": 1,
    "tags": 1, "as_of": 1, "comparisons": 1, "label_history": 1,
    **{f"signals.{s}.{part}": 1 for s in ("fork", "stars_net", "pypi_downloads", "docker_pulls")
       for part in ("latest", "series")},
}


def _asset_version() -> str:
    """A short hash of the CSS and JS, appended to their URLs so a deploy busts caches."""
    digest = hashlib.sha256()
    for name in ("site.css", "site.js"):
        digest.update((STATIC_DIR / name).read_bytes())
    return digest.hexdigest()[:10]


REPO_URL = "https://github.com/manavvp/halfwave"
# The public address, for link previews (og:url, og:image), which need absolute URLs.
SITE_URL = os.environ.get("SITE_URL", "https://www.thehalfwave.com").rstrip("/")
templates = Jinja2Templates(directory=HERE / "templates")
templates.env.filters["day"] = view.day_text
templates.env.globals.update(
    asset_v=_asset_version(), faq=view.FAQ, repo_url=REPO_URL, site_url=SITE_URL,
    suggest_url=f"{REPO_URL}/issues/new?template=suggest-project.yml",
)
router = APIRouter(include_in_schema=False)


def _page(request: Request, name: str, context: dict[str, Any], status: int = 200) -> HTMLResponse:
    response = templates.TemplateResponse(request, name, context, status_code=status)
    response.headers["Cache-Control"] = PAGE_CACHE if status == 200 else "no-store"
    return response


def _error(request: Request, status: int, title: str, message: str) -> HTMLResponse:
    return _page(request, "error.html",
                 {"title": title, "message": message, "code": status, "stamp": None}, status)


def _unavailable(request: Request) -> HTMLResponse:
    return _error(request, 503, "Data unavailable",
                  "The data store isn't answering. Try again in a few minutes.")


def _row(doc: dict[str, Any]) -> dict[str, Any]:
    comps = doc.get("comparisons") or []
    adoption = []
    for _, sig, name, _ in view.proxies(doc):
        c = view.comparison(doc, sig)
        g = c["adoption"]["growth"] if c else view.growth14(view.values(view.signal(doc, sig)))
        adoption.append({
            "name": name, "avg": view.compact(view.avg14(doc, sig)), "growth": view.growth(g),
            "weak": bool(c) and c["label"] == "insufficient_data",
            "spark": sparkline(view.values(view.signal(doc, sig)), ADOPTION),
        })
    att = view.attention_growth(doc)
    stars = view.avg14(doc, "stars_net")
    return {
        "id": doc["_id"], "name": doc["name"], "type": doc["entity_type"],
        "repo": doc.get("github_repo"), "badges": view.badges(doc),
        "stars": view.compact(stars), "fork_avg": view.compact(view.avg14(doc, "fork")),
        "att": view.growth(att),
        "att_weak": bool(comps) and all(c["label"] == "insufficient_data" for c in comps),
        "spark_fork": sparkline(view.values(view.signal(doc, "fork")), ATTENTION),
        "adoption": adoption, "chips": view.chips(doc),
        "sort_stars": "" if stars is None else f"{stars:.4f}",
        "sort_forks": "" if att is None else f"{att:.4f}",
    }


def _sorted(rows: list[dict[str, Any]], sort: str) -> list[dict[str, Any]]:
    if sort == "name":
        return sorted(rows, key=lambda r: r["name"].lower())
    key = "sort_stars" if sort == "stars" else "sort_forks"
    present = sorted((r for r in rows if r[key]), key=lambda r: float(r[key]), reverse=True)
    return present + sorted((r for r in rows if not r[key]), key=lambda r: r["name"].lower())


def _matches(row: dict[str, Any], type_key: str | None, q: str) -> bool:
    q = q.strip().lower()
    hay = f"{row['name']} {row['id']} {row['repo'] or ''}".lower()
    return (not type_key or row["type"] == type_key) and (not q or q in hay)


@router.get("/", response_class=HTMLResponse)
def index(request: Request, collection: EntitiesCollection, type: str | None = None,
          sort: str = "stars", q: str = "") -> HTMLResponse:
    try:
        docs = list(collection.find({}, LIST_FIELDS))
    except PyMongoError:
        return _unavailable(request)
    if not docs:
        return _error(request, 503, "No data yet",
                      "The daily sync hasn't written any projects. Try again after it runs.")
    types = [t for t in view.ordered_types() if any(d["entity_type"] == t for d in docs)]
    type_key = type if type in types else None
    show_list = bool(type_key) or type == "all" or bool(q.strip())
    sort = sort if sort in SORTS else "stars"
    rows = _sorted([_row(d) for d in docs], sort)
    for r in rows:
        r["hidden"] = not _matches(r, type_key, q)
    held = {t: view.held_lines(d for d in docs if d["entity_type"] == t) for t in types}
    held["all"] = view.held_lines(docs)
    if q.strip():
        title = f"Results for “{q.strip()}”"
    elif type_key:
        title = view.type_names(type_key)[0]
    else:
        title = "Every tracked project"
    return _page(request, "index.html", {
        "view": "list" if show_list else "start",
        "stamp": view.as_of(docs),
        "tiles": [view.tile(t, docs) for t in types],
        "types": [(t, view.type_names(t)[0]) for t in types],
        "tracked": len(docs),
        "rows": rows, "shown": sum(not r["hidden"] for r in rows),
        "type_key": type_key, "sort": sort, "sorts": SORTS, "q": q, "title": title,
        "held": held,
    })


def _stat(label: str, cls: str, value: float | None, g: float | None, weak: bool,
          missing: str) -> dict[str, Any]:
    """One number tile; cls is 'att' or 'ad', the signal class that colours its key."""
    number, unit = view.split_unit(value)
    return {"label": label, "cls": cls, "has": value is not None, "number": number,
            "unit": unit, "growth": view.growth(g), "weak": weak, "missing": missing}


@router.get("/projects/{entity_id}", response_class=HTMLResponse)
def project(request: Request, entity_id: str, collection: EntitiesCollection) -> HTMLResponse:
    try:
        doc = collection.find_one({"_id": entity_id})
    except PyMongoError:
        return _unavailable(request)
    if doc is None:
        return _error(request, 404, "Not tracked",
                      "No project with that id. The start page lists every tracked project.")
    plural, singular = view.type_names(doc["entity_type"])
    ps = view.proxies(doc)
    comps = doc.get("comparisons") or []
    cp = view.comparison(doc, "pypi_downloads")
    cd = view.comparison(doc, "docker_pulls")
    stars = view.signal(doc, "stars_net")
    stats = [
        _stat("Stars / day", "att", view.avg14(doc, "stars_net"),
              view.growth14(view.values(stars)), False, "No star data"),
        _stat("Forks / day", "att", view.avg14(doc, "fork"), view.attention_growth(doc),
              bool(comps) and all(c["label"] == "insufficient_data" for c in comps),
              "No fork data"),
        _stat("PyPI / day", "ad", view.avg14(doc, "pypi_downloads"),
              cp["adoption"]["growth"] if cp else None,
              bool(cp) and cp["label"] == "insufficient_data", "No PyPI package"),
        _stat("Docker / day", "ad", view.avg14(doc, "docker_pulls"),
              cd["adoption"]["growth"] if cd else None,
              bool(cd) and cd["label"] == "insufficient_data", "No Docker Hub image"),
    ]
    history: dict[str, list[dict[str, str]]] = {}
    for h in doc.get("label_history") or []:
        code, text = view.LABELS[h["label"]]
        history.setdefault(h["adoption_signal"], []).append(
            {"code": code, "title": f"{view.day_text(h['date'])}: {text}"})
    hist_rows = [(name, history.get(sig, [])[-view.HISTORY_DAYS:]) for _, sig, name, _ in ps]

    acts = []
    for sig, name in (("pr_opened", "PRs opened"), ("pr_merged", "PRs merged"),
                      ("issue_opened", "Issues opened"), ("release", "Releases")):
        block = view.signal(doc, sig)
        if not block or not block.get("series"):
            continue
        totals = view.weekly(view.values(block))
        last_day = block["series"][-1][0]
        ends = [view.day_text(_minus_days(last_day, 7 * (len(totals) - 1 - i)))
                for i in range(len(totals))]
        acts.append({
            "name": name, "total": f"{totals[-1]:,}", "end": ends[-1],
            "start": view.day_text(_minus_days(last_day, 7 * len(totals) - 1)),
            "svg": bars(totals, [f"Week to {e}: {t:,}" for e, t in zip(ends, totals,
                                                                       strict=True)]),
        })
    quality = []
    rc = doc.get("reconciliation")
    if rc:
        quality.append(f"{rc['fork_events_7d']:,} forks counted in the 7 days to "
                       f"{view.day_text(rc['date'])}; GitHub's own fork counter rose "
                       f"{rc['counter_change_7d']:,}.")
    for sig, name in (("stars_net", "Star counts"), ("docker_pulls", "Docker Hub pulls"),
                      ("pypi_downloads", "PyPI downloads")):
        missing = (view.signal(doc, sig) or {}).get("missing_days") or []
        if missing:
            quality.append(f"{name}: no data for {view.missed_text(missing)}")

    links = [("GitHub", f"https://github.com/{doc['github_repo']}")]
    if doc.get("pypi_package"):
        links.append(("PyPI", f"https://pypi.org/project/{doc['pypi_package']}/"))
    if doc.get("docker_image"):
        links.append(("Docker Hub", f"https://hub.docker.com/r/{doc['docker_image']}"))
    chart = {
        "name": doc["name"],
        "proxies": [{"key": key, "name": name, "unit": unit} for key, _, name, unit in ps],
        "fork": view.series_json(view.signal(doc, "fork")),
        "stars": view.series_json(stars),
        **{key: view.series_json(view.signal(doc, sig)) for key, sig, _, _ in ps},
    }
    return _page(request, "project.html", {
        "doc": doc, "plural": plural, "singular": singular, "stamp": doc.get("as_of"),
        "links": links, "badges": view.badges(doc), "chips": view.chips(doc), "stats": stats,
        "has_adoption": bool(ps), "hist_rows": hist_rows, "acts": acts, "quality": quality,
        "chart": chart,
    })


def _minus_days(iso: str, n: int) -> str:
    return (dt.date.fromisoformat(iso[:10]) - dt.timedelta(days=n)).isoformat()
