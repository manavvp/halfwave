"""API failure drills against the real Atlas data (D030). Read-only: nothing is written.

  0  baseline: real data                 -> /health 200 with 25 documents, /entities 25 rows,
                                            /entity/vllm has every top-level field
  1  Atlas unreachable                   -> every endpoint answers a clean 503, no stack trace
  2  the API's credentials try to write  -> MongoDB refuses: the public server can't change data
  3  bad input                           -> unknown id 404, unknown sort or type 422

    MONGODB_READ_URI=... python drills/api_drills.py

Runs the app in-process with its real startup (lifespan), so it opens a real Atlas client.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fastapi.testclient import TestClient  # noqa: E402
from pymongo import MongoClient  # noqa: E402
from pymongo.errors import OperationFailure  # noqa: E402

from serving.api.main import app  # noqa: E402

# Nothing listens on port 1, so server selection fails after the client's timeout.
UNREACHABLE = "mongodb://127.0.0.1:1/"
DOC_FIELDS = {"entity_id", "name", "entity_type", "aliases", "github_repo", "pypi_package",
              "docker_image", "adoption_proxy_notes", "as_of", "comparisons", "label_history",
              "signals", "reconciliation", "synced_at"}


def main() -> int:
    real_uri = os.environ["MONGODB_READ_URI"]
    results: list[bool] = []

    def check(name: str, expected: object, observed: object) -> None:
        results.append(expected == observed)
        print(f"{'PASS' if expected == observed else 'FAIL'}  {name}: "
              f"expected {expected}, observed {observed}")

    print("baseline: the real data")
    with TestClient(app) as c:  # a context manager runs the lifespan: a real Atlas client
        health = c.get("/health")
        check("/health", (200, "ok", 25), (health.status_code, health.json()["status"],
                                           health.json()["documents"]))
        check("/entities returns 25 rows", 25, len(c.get("/entities").json()))
        check("/entity/vllm has every field", set(), DOC_FIELDS - set(c.get("/entity/vllm").json()))

        print("drill 3: bad input")
        check("unknown id", 404, c.get("/entity/ray-serve").status_code)
        bad = [c.get("/entities?sort=hype"), c.get("/entities?type=vector_db")]
        check("unknown sort / type", [422, 422], [b.status_code for b in bad])

    print("drill 1: Atlas unreachable")
    os.environ["MONGODB_READ_URI"] = UNREACHABLE
    try:
        with TestClient(app) as c:
            answers = [c.get(p) for p in ("/health", "/entities", "/entity/vllm")]
            check("every endpoint is 503", [503] * 3, [a.status_code for a in answers])
            check("no stack trace in the body", True,
                  all(a.json() == {"detail": "The data store is unavailable. Try again shortly."}
                      for a in answers))
    finally:
        os.environ["MONGODB_READ_URI"] = real_uri

    print("drill 2: the API's credentials try to write")
    coll = MongoClient(real_uri, serverSelectionTimeoutMS=10_000)["radar"]["entities"]
    try:
        coll.update_one({"_id": "vllm"}, {"$set": {"defaced": True}})
        refused = "written"
    except OperationFailure as e:
        refused = e.details.get("codeName", "refused")
    check("MongoDB refuses the write", "AtlasError", refused)

    print(f"\n{sum(results)}/{len(results)} checks passed")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
