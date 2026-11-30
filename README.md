# Halfwave: AI-Infra Adoption Radar

Tracks ~25 AI-infrastructure projects (inference engines, serving frameworks, local runtimes,
LLM gateways) and asks one question: **does rising attention translate into observable adoption?**
Every derived signal traces back to its source records.

```
sources → Python producers → Kafka → Bronze (Structured Streaming) → Silver (SDP)
        → Gold (dbt) → MongoDB → FastAPI (API + website, on Vercel)
```

**Status:** work in progress. See [docs/SPEC.md](docs/SPEC.md) for scope and timeline, and
[docs/decisions.md](docs/decisions.md) for the reasoning behind each design choice.

## Website

The site is rendered by the same FastAPI app as the API (D031): a start screen with the four
project types, a list per type, and a page per project with its attention and adoption numbers.
Code in [serving/web/](serving/web/). Run it locally with `MONGODB_READ_URI` set:

```
pip install -e ".[dev,api]"
uvicorn serving.web.app:app --reload        # http://127.0.0.1:8000, API docs at /docs
```

Pages are cached at the edge for an hour and served stale if MongoDB is down
([runbook](docs/runbook.md)). Atlas network access is open to any IP with strong, read-only
credentials, because serverless egress IPs aren't fixed.
