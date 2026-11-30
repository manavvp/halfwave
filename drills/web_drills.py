"""Website failure drills against the real Atlas data (D031). Read-only: nothing is written.

  0  baseline: real data      -> start page 200 with every project as a row; every project page
                                 renders 200 (catches a document shape the fixtures don't have)
  1  Atlas unreachable        -> start and project pages answer a 503 page, marked no-store, so
                                 the CDN keeps serving its last good copy (stale-if-error)
  2  unknown project / input  -> 404 page, never cached; unknown type and sort fall back to the
                                 start screen instead of erroring
  3  page weight              -> start page under 250 KB, project pages under 60 KB (uncompressed)

    MONGODB_READ_URI=... python drills/web_drills.py

Runs the app in-process with its real startup, so it opens a real Atlas client. The CDN half of
drill 1 (a cached page survives the outage) needs the deployed site: see the runbook.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fastapi.testclient import TestClient  # noqa: E402
from pymongo import MongoClient  # noqa: E402

from serving.sync_mongo import COLLECTION, DATABASE  # noqa: E402
from serving.web.app import app  # noqa: E402
from serving.web.pages import PAGE_CACHE  # noqa: E402

UNREACHABLE = "mongodb://127.0.0.1:1/"
START_BUDGET, PROJECT_BUDGET = 250_000, 60_000


def main() -> int:
    real_uri = os.environ["MONGODB_READ_URI"]
    results: list[bool] = []

    def check(name: str, expected: object, observed: object) -> None:
        results.append(expected == observed)
        print(f"{'PASS' if expected == observed else 'FAIL'}  {name}: "
              f"expected {expected}, observed {observed}")

    ids = sorted(d["_id"] for d in MongoClient(real_uri, serverSelectionTimeoutMS=10_000)
                 [DATABASE][COLLECTION].find({}, {"_id": 1}))

    print("baseline: the real data")
    with TestClient(app) as c:
        start = c.get("/")
        check("start page", (200, PAGE_CACHE), (start.status_code,
                                                start.headers.get("cache-control")))
        check("one row per project", len(ids), start.text.count('class="prow grid-row"'))
        pages = {i: c.get(f"/projects/{i}") for i in ids}
        check("every project page renders", [], [i for i, r in pages.items()
                                                 if r.status_code != 200])

        print("drill 2: unknown project and input")
        missing = c.get("/projects/ray-serve")
        check("unknown project", (404, "no-store"), (missing.status_code,
                                                     missing.headers.get("cache-control")))
        odd = c.get("/?type=vector_db&sort=hype")
        check("unknown type and sort", (200, True), (odd.status_code,
                                                     'data-view="start"' in odd.text))

        print("drill 3: page weight")
        check("start page under budget", True, len(start.content) < START_BUDGET)
        heaviest = max(pages, key=lambda i: len(pages[i].content))
        check(f"heaviest project page ({heaviest}) under budget", True,
              len(pages[heaviest].content) < PROJECT_BUDGET)
        print(f"      start {len(start.content):,} B; {heaviest} "
              f"{len(pages[heaviest].content):,} B")

    print("drill 1: Atlas unreachable")
    os.environ["MONGODB_READ_URI"] = UNREACHABLE
    try:
        with TestClient(app) as c:
            down = [c.get("/"), c.get("/projects/vllm")]
            check("both pages 503", [503, 503], [r.status_code for r in down])
            check("never cached", ["no-store"] * 2, [r.headers.get("cache-control") for r in down])
            check("a page, not a stack trace", True,
                  all("Data unavailable" in r.text and "Traceback" not in r.text for r in down))
    finally:
        os.environ["MONGODB_READ_URI"] = real_uri

    print(f"\n{sum(results)}/{len(results)} checks passed")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
