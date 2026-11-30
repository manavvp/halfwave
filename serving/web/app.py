"""The deployed app: the read-only API (D030) plus the website's pages (D031).

The API module stays usable on its own (`uvicorn serving.api.main:app`); this entrypoint adds
the pages and static files to the same app, so one deployment serves both.

    uvicorn serving.web.app:app --reload        (needs MONGODB_READ_URI)
"""

from __future__ import annotations

import mimetypes

from fastapi.staticfiles import StaticFiles

from serving.api.main import app
from serving.web.pages import STATIC_DIR, router

# Some Linux images don't map .woff2; browsers want font/woff2 for preloaded fonts.
mimetypes.add_type("font/woff2", ".woff2")

app.include_router(router)
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

__all__ = ["app"]
