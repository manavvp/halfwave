"""What the website shows, computed from serving documents (D029, D031).

Pure Python: documents in, plain dicts and strings out. No FastAPI, no Mongo, so every number
and label the pages print is unit-tested on its own. Display copy lives here too, so the copy
lint in tests/test_web.py sees all of it.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from producers.registry import ENTITY_TYPES

Doc = Mapping[str, Any]

# Display order and names for the registry's types. A type added to the YAML without a name
# here still renders, with a name made from its key.
TYPE_NAMES = {
    "inference_engine": ("Inference engines", "Inference engine"),
    "local_runtime": ("Local runtimes", "Local runtime"),
    "serving_framework": ("Serving frameworks", "Serving framework"),
    "llm_gateway": ("LLM gateways", "LLM gateway"),
}
LABELS = {
    "attention_without_adoption": ("aw", "Attention without adoption"),
    "adoption_without_attention": ("dw", "Adoption without attention"),
    "both_rising": ("br", "Both rising"),
    "both_falling": ("bf", "Both falling"),
    "no_clear_divergence": ("nd", "No divergence"),
    "insufficient_data": ("id", "Too little data"),
}
NOTABLE = {"attention_without_adoption", "adoption_without_attention", "both_rising",
           "both_falling"}
REASONS = {
    "low_coverage": "Too few days with data in the window",
    "low_attention_volume": "Under 10 forks in the prior 14 days",
    "low_adoption_volume": "Under 50 a day for this source",
}
# Adoption proxies in display order: key, signal, short name, unit.
PROXIES = (("pypi", "pypi_downloads", "PyPI", "downloads"),
           ("docker", "docker_pulls", "Docker", "pulls"))
# Registry tags (D032) and their badge text; True marks a control project.
TAGS = {
    "control_archived": ("Control · archived", True),
    "control_inactive": ("Control · inactive", True),
    "pypi_client_sdk": ("PyPI = client SDK", False),
    "pypi_third_party": ("PyPI = third-party binding", False),
    "pypi_mostly_dependency": ("PyPI = mostly a dependency", False),
    "pypi_undercounts": ("PyPI undercounts", False),
    "transitive_installs": ("Transitive installs", False),
    "docker_undercounts": ("Docker undercounts", False),
    "docker_controller_image": ("Docker = controller image", False),
    "docker_main_install": ("Docker is main install", False),
    "ships_on_ngc": ("Ships on NVIDIA NGC", False),
    "built_from_source": ("Often built from source", False),
    "desktop_installs_unseen": ("Desktop installs unseen", False),
    "apple_silicon_only": ("Apple silicon only", False),
    "images_per_model": ("Images built per model", False),
}
SPARK_DAYS = 90
HISTORY_DAYS = 30
HELD_DAYS = 3
MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")
FAQ = (
    ("What counts as attention?",
     "Stars and forks, both from GitHub. Stars are the daily change in each repo's star "
     "count, recorded since 30 Oct 2026. Forks are counted one by one and go back to "
     "August, so readings compare forks with adoption for now."),
    ("What counts as adoption?",
     "Daily PyPI downloads, excluding mirrors, and the daily change in Docker Hub pulls. Some "
     "packages are client SDKs, so every project page says what its numbers measure."),
    ("How is a reading decided?",
     "Each number is a 14-day average compared with the 14 days before. Attention without "
     "adoption means forks grew more than 20% while adoption grew 5% or less. The reverse is "
     "adoption without attention."),
    ("Why do small projects say “too little data”?",
     "A reading needs at least 10 forks in the prior 14 days and 50 downloads or pulls a day. "
     "Below that, a change from 2 forks to 4 would read as +100%."),
    ("Why do some projects have no Docker numbers?",
     "Many ship images on GitHub’s or NVIDIA’s registries, which publish no pull "
     "counts. 13 of the 25 projects have a Docker Hub image."),
    ("Can I use the data?",
     "Every project has a JSON endpoint, refreshed daily, listed in the API docs. The pipeline "
     "that builds it is open source on GitHub."),
)


# ---------- formatting ----------

def type_names(key: str) -> tuple[str, str]:
    """(plural, singular) display names for an entity type."""
    if key in TYPE_NAMES:
        return TYPE_NAMES[key]
    words = key.replace("_", " ").capitalize()
    return words + "s", words


def ordered_types() -> list[str]:
    """Known types in display order, then any new registry type alphabetically."""
    known = [t for t in TYPE_NAMES if t in ENTITY_TYPES]
    return known + sorted(ENTITY_TYPES - set(known))


def compact(n: float | None) -> str:
    """101070 -> '101K', 3786827 -> '3.79M', 48.29 -> '48.3', -2.5 -> '−2.5'."""
    if n is None:
        return "–"
    if n == 0:
        return "0"
    a, sign = abs(n), "−" if n < 0 else ""
    if a >= 1e6:
        body = f"{a / 1e6:.{1 if a >= 1e7 else 2}f}".rstrip("0").rstrip(".") + "M"
    elif a >= 1e4:
        body = f"{round(a / 1e3)}K"
    elif a >= 1e3:
        body = f"{a / 1e3:.1f}".removesuffix(".0") + "K"
    elif a >= 100:
        body = str(round(a))
    elif a >= 10:
        body = f"{a:.1f}".removesuffix(".0")
    else:
        body = f"{a:.1f}"
    return sign + body


def split_unit(n: float | None) -> tuple[str, str]:
    """compact() split into number and unit: 101070 -> ('101', 'K')."""
    s = compact(n)
    return (s[:-1], s[-1]) if s[-1] in "KM" else (s, "")


def growth(g: float | None) -> dict[str, Any] | None:
    """A growth ratio as display parts: 0.098 -> {'pct': 10, 'dir': 1, 'text': '+10%'}."""
    if g is None:
        return None
    pct = round(g * 100)
    direction = (pct > 0) - (pct < 0)
    sign = {1: "+", -1: "−", 0: ""}[direction]
    return {"pct": pct, "dir": direction, "text": f"{sign}{abs(pct)}%"}


def day_text(iso: str, year: bool = False) -> str:
    d = dt.date.fromisoformat(iso[:10])
    return f"{d.day} {MONTHS[d.month - 1]}" + (f" {d.year}" if year else "")


def missed_text(days: Sequence[str]) -> str:
    """Consecutive dates become ranges: ['2026-11-17', '2026-11-18', '2026-11-20'] ->
    '17–18 Nov, 20 Nov'."""
    if not days:
        return ""
    parsed = sorted(dt.date.fromisoformat(d) for d in days)
    runs: list[list[dt.date]] = [[parsed[0], parsed[0]]]
    for d in parsed[1:]:
        if d - runs[-1][1] == dt.timedelta(days=1):
            runs[-1][1] = d
        else:
            runs.append([d, d])

    def run(a: dt.date, b: dt.date) -> str:
        if a == b:
            return day_text(a.isoformat())
        if a.month == b.month:
            return f"{a.day}–{day_text(b.isoformat())}"
        return f"{day_text(a.isoformat())} – {day_text(b.isoformat())}"

    return ", ".join(run(a, b) for a, b in runs)


# ---------- series ----------

def values(signal: Mapping[str, Any] | None) -> list[float | None]:
    """A signal block's daily values, oldest first (the series is a contiguous date spine)."""
    return [v for _, v in (signal or {}).get("series", [])]


def avg7(vals: Sequence[float | None]) -> list[float | None]:
    """Trailing 7-day average over the days that have data (None where a week has none)."""
    out: list[float | None] = []
    for i in range(len(vals)):
        window = [v for v in vals[max(0, i - 6): i + 1] if v is not None]
        out.append(sum(window) / len(window) if window else None)
    return out


def growth14(vals: Sequence[float | None]) -> float | None:
    """Last 14 days vs the 14 before, averaging days with data; None under 7 days in either."""
    cur = [v for v in vals[-14:] if v is not None]
    prior = [v for v in vals[-28:-14] if v is not None]
    if len(cur) < 7 or len(prior) < 7:
        return None
    before = sum(prior) / len(prior)
    return sum(cur) / len(cur) / before - 1 if before > 0 else None


def weekly(vals: Sequence[float | None], weeks: int = 13) -> list[int]:
    """Totals of the last `weeks` 7-day blocks, oldest first, ending on the newest day."""
    tail = list(vals[-weeks * 7:])
    tail = [None] * (weeks * 7 - len(tail)) + tail
    return [int(sum(v or 0 for v in tail[i * 7: i * 7 + 7])) for i in range(weeks)]


# ---------- per document ----------

def signal(doc: Doc, name: str) -> Mapping[str, Any] | None:
    return (doc.get("signals") or {}).get(name)


def avg14(doc: Doc, name: str) -> float | None:
    return ((signal(doc, name) or {}).get("latest") or {}).get("avg_14d")


def proxies(doc: Doc) -> list[tuple[str, str, str, str]]:
    """The adoption proxies this project has data for."""
    return [p for p in PROXIES if signal(doc, p[1])]


def comparison(doc: Doc, signal_name: str) -> Mapping[str, Any] | None:
    return next((c for c in doc.get("comparisons") or []
                 if c["adoption_signal"] == signal_name), None)


def attention_growth(doc: Doc) -> float | None:
    """Fork growth: from the comparison when there is one, else from the series."""
    comps = doc.get("comparisons") or []
    if comps:
        return comps[0]["attention"]["growth"]
    return growth14(values(signal(doc, "fork")))


def badges(doc: Doc) -> list[tuple[str, bool]]:
    """(text, is_control) chips: registry tags when the document has them, plus coverage."""
    out = [TAGS[t] for t in doc.get("tags") or [] if t in TAGS]
    has_pypi, has_docker = bool(doc.get("pypi_package")), bool(doc.get("docker_image"))
    if not has_pypi and not has_docker:
        out.append(("Attention only", False))
    elif has_pypi and not has_docker:
        out.append(("PyPI only", False))
    elif has_docker and not has_pypi:
        out.append(("Docker only", False))
    return out


def chip(c: Mapping[str, Any], prefix: str | None) -> dict[str, Any]:
    code, text = LABELS[c["label"]]
    return {"code": code, "text": text, "prefix": prefix,
            "reason": REASONS.get(c.get("insufficient_reason") or "")}


def chips(doc: Doc) -> list[dict[str, Any]]:
    ps = proxies(doc)
    out = []
    for _, sig, name, _ in ps:
        c = comparison(doc, sig)
        if c:
            out.append(chip(c, name if len(ps) > 1 else None))
    return out


def held(doc: Doc) -> list[tuple[str, str]]:
    """(label, proxy name) for notable labels that held on the last HELD_DAYS days."""
    by_proxy: dict[str, list[str]] = {}
    for h in doc.get("label_history") or []:
        by_proxy.setdefault(h["adoption_signal"], []).append(h["label"])
    names = {sig: name for _, sig, name, _ in PROXIES}
    out = []
    for sig, labels in by_proxy.items():
        last = labels[-HELD_DAYS:]
        if len(last) == HELD_DAYS and len(set(last)) == 1 and last[0] in NOTABLE:
            out.append((last[0], names.get(sig, sig)))
    return out


def held_lines(docs: Iterable[Doc]) -> list[str]:
    """One sentence per notable label: 'Attention without adoption, held 3+ days: KServe
    (PyPI, Docker) · Xinference (PyPI)'."""
    grouped: dict[str, dict[str, list[str]]] = {}
    for d in docs:
        for label, proxy in held(d):
            grouped.setdefault(label, {}).setdefault(d["name"], []).append(proxy)
    return [f"{LABELS[label][1]}, held {HELD_DAYS}+ days: "
            + " · ".join(f"{name} ({', '.join(ps)})" for name, ps in projects.items())
            for label, projects in sorted(grouped.items(), key=lambda kv: LABELS[kv[0]][0])]


def stars_key(doc: Doc) -> float:
    s = avg14(doc, "stars_net")
    return s if s is not None else float("-inf")


def tile(type_key: str, docs: Sequence[Doc]) -> dict[str, Any]:
    members = sorted((d for d in docs if d["entity_type"] == type_key), key=stars_key,
                     reverse=True)
    names = ", ".join(d["name"] for d in members[:3])
    if len(members) > 3:
        names += f" +{len(members) - 3}"
    plural, _ = type_names(type_key)
    return {"key": type_key, "label": plural, "count": len(members), "names": names}


def as_of(docs: Iterable[Doc]) -> str | None:
    return max((d["as_of"] for d in docs if d.get("as_of")), default=None)


def series_json(sig: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """A signal's series for the page's chart script: start date, values, missed days."""
    if not sig or not sig.get("series"):
        return None
    return {"start": sig["series"][0][0], "v": values(sig),
            "missing": list(sig.get("missing_days") or [])}
