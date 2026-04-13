# CortexOps

CortexOps is a local-first AIOps platform that ingests scheduled Splunk search results, detects anomalies, routes incidents through a LangGraph workflow, and streams agent activity to a React control surface.

It is built to demonstrate an end-to-end operator loop:

- ingest telemetry from Splunk saved-search history
- detect threshold-based anomalies before invoking LLM reasoning
- summarize and route alerts with local Ollama models
- stream alerts and runtime signals through Redis and WebSockets
- capture operator feedback in PostgreSQL with pgvector similarity search

## Architecture

![CortexOps high-level design](docs/assets/hld.svg)

Core building blocks:

- Splunk Enterprise for scheduled search execution and result retrieval
- FastAPI for APIs, polling, health probes, feedback endpoints, and WebSocket fanout
- LangGraph for alert summarization, orchestration, and specialist routing
- Ollama for summarization, orchestration, and embeddings
- Redis Streams for event transport
- PostgreSQL plus pgvector for feedback persistence and semantic retrieval
- React plus Vite for the live operator dashboard

The LangGraph execution model is documented separately in [docs/langgraph-workflow.md](docs/langgraph-workflow.md).

## What The System Does

1. Splunk runs a scheduled saved search such as `aiops_local_metrics_rollup`.
2. The backend fetches the latest job SID and result rows through the Splunk REST API.
3. Result rows are normalized into structured metrics.
4. Thresholding logic decides whether an alert should be emitted.
5. LangGraph executes `summarize -> orchestrator -> specialist -> event builder`.
6. Final alert events are published to Redis and broadcast to WebSocket clients.
7. The React dashboard shows recent alerts, agent signals, and health state.
8. Operator feedback is stored in PostgreSQL and embedded for similarity lookup.

## Repository Layout

- `backend/app/` FastAPI application, Splunk ingestion, thresholding, workflow, Redis, and feedback storage
- `frontend/` React dashboard and Vite app
- `docs/` architecture, local setup, and workflow documentation
- `docs/assets/` rendered SVG and PNG diagrams used by the docs
- `docs/diagrams/` Mermaid source files for regenerating architecture diagrams
- `scripts/` local environment bootstrap scripts
- `sample-data/` sample telemetry used to seed the local Splunk replica

## Local Development

### Prerequisites

- Docker Desktop with Linux containers enabled
- Python environment for running the FastAPI backend locally
- Ollama running locally if you want summarization, orchestration, and embeddings enabled

### 1. Configure environment

Copy `.env.example` to `.env` and adjust any credentials or endpoints you need.

Important defaults:

- Splunk REST API: `https://localhost:8089`
- FastAPI app: `http://127.0.0.1:8001`
- Frontend: `http://localhost:5173`
- Redis: `redis://localhost:6379/0`
- PostgreSQL: `postgresql+psycopg2://admin:admin@localhost:5432/metricsdb`

### 2. Start infrastructure

Start the local backing services:

```powershell
docker compose up -d redis postgres frontend
```

Start the optional local Splunk replica:

```powershell
docker compose --profile splunk up -d splunk
powershell -ExecutionPolicy Bypass -File .\scripts\bootstrap-local-splunk.ps1
```

### 3. Run the backend

Run the FastAPI app locally on port `8001` so it does not conflict with Splunk Web on `8000`.

```powershell
uvicorn backend.app.main:app --reload --port 8001
```

### 4. Open the UI

Once the frontend container is running, open:

- `http://localhost:5173` for the dashboard
- `http://127.0.0.1:8001/docs` for the FastAPI OpenAPI UI

## Key API Surfaces

- `/health` overall backend health
- `/health/splunk` Splunk connectivity probe
- `/pipeline/run` manual pipeline trigger
- `/alerts/recent` recent alert history
- `/signals/recent` recent workflow signal history
- `/feedback` operator feedback submission
- `/feedback/similar` semantic lookup over prior feedback
- `/ws/alerts` alert WebSocket stream
- `/ws/signals` workflow-signal WebSocket stream

## Documentation

- [docs/hld.md](docs/hld.md) overall high-level design
- [docs/langgraph-workflow.md](docs/langgraph-workflow.md) workflow-specific design
- [docs/local-splunk.md](docs/local-splunk.md) local Splunk setup and bootstrap flow

## Diagrams

- [docs/assets/hld.svg](docs/assets/hld.svg)
- [docs/assets/hld.png](docs/assets/hld.png)
- [docs/assets/langgraph-workflow.svg](docs/assets/langgraph-workflow.svg)
- [docs/assets/langgraph-workflow.png](docs/assets/langgraph-workflow.png)

Mermaid sources live in:

- [docs/diagrams/hld.mmd](docs/diagrams/hld.mmd)
- [docs/diagrams/langgraph-workflow.mmd](docs/diagrams/langgraph-workflow.mmd)

## Current Scope

This repository is a strong local-development prototype, not yet a production deployment package. The current implementation intentionally keeps polling, orchestration, API serving, and WebSocket fanout close together so the entire AIOps loop can be developed and observed from one workspace.