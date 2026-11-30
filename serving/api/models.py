"""Response shapes for the API (D030).

FastAPI validates every response against these and publishes them in the OpenAPI docs at
/docs. The full entity document isn't modelled here: it passes through as the sync stored it,
and its shape is documented in serving/documents.py and D029.
"""

from __future__ import annotations

import datetime as dt
from enum import StrEnum

from pydantic import BaseModel, Field

from producers.registry import ENTITY_TYPES

# Built from the registry's list, so the API can't drift from what the YAML allows.
EntityType = StrEnum("EntityType", sorted(ENTITY_TYPES))


class SortKey(StrEnum):
    name = "name"
    forks_14d = "forks_14d"
    stars_14d = "stars_14d"
    attention_growth = "attention_growth"
    pypi_growth = "pypi_growth"
    docker_growth = "docker_growth"


class AdoptionSummary(BaseModel):
    signal: str = Field(description="pypi_downloads or docker_pulls")
    avg_14d: float | None = Field(description="Average per day with data, last 14 days")
    growth: float | None = Field(description="Last 14 days vs the 14 before, minus 1")
    label: str
    insufficient_reason: str | None


class EntitySummary(BaseModel):
    """One leaderboard row: the latest comparison and the headline 14-day averages."""

    id: str
    name: str
    entity_type: str
    as_of: str | None = Field(description="Newest day gold has for any of this entity's signals")
    comparison_date: str | None
    forks_avg_14d: float | None
    stars_avg_14d: float | None
    attention_growth: float | None = Field(description="Forks, last 14 days vs the 14 before")
    pypi: AdoptionSummary | None
    docker: AdoptionSummary | None


class Health(BaseModel):
    status: str
    documents: int
    as_of: str | None = Field(description="Newest as_of across all documents")
    synced_at: dt.datetime | None = Field(description="When the daily sync last wrote")
