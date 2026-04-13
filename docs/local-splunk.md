# Local Splunk Replica

This compose stack now includes an optional Splunk Enterprise container for local development.

## Prerequisites

- Docker Desktop running Linux containers
- WSL2 enabled on Windows
- At least 8 GB RAM available to Docker for a smoother Splunk startup

## Start only Splunk

1. Copy `.env.example` to `.env` and set a real admin password.
2. Run `docker compose --profile splunk up -d splunk`.
3. Run `powershell -ExecutionPolicy Bypass -File .\scripts\bootstrap-local-splunk.ps1`.
4. Run `uvicorn backend.app.main:app --reload --port 8001` to expose the FastAPI probe endpoints locally without colliding with Splunk Web on port `8000`.
5. Run `docker compose up -d redis postgres` if you want Redis Streams and feedback persistence enabled locally.
6. Run `docker compose up -d frontend` if you want the React control surface in Docker at `http://localhost:5173`.

## Endpoints

- Splunk Web: http://localhost:8000
- Splunk REST API: https://localhost:8089
- HTTP Event Collector: https://localhost:8088

Login with `admin` and the password from `.env`.

## Why this setup

- Uses the official `splunk/splunk` image
- Persists configuration and indexed data with Docker volumes
- Exposes the REST management port needed by `backend/app/splunk_client.py`
- Keeps Splunk behind the `splunk` compose profile so it does not start unless requested

## Notes

- The first boot can take several minutes.
- The REST API on port 8089 is typically HTTPS with a self-signed certificate in local setups.
- For the backend, set `SPLUNK_BASE_URL=https://localhost:8089` and either disable SSL verification locally or trust the certificate.
- The bootstrap script upserts the saved search named `aiops_local_metrics_rollup` and skips sample-data reimport once local sample events already exist.
- That saved search emits rows in the shape expected by the backend: `service`, `latency`, `error_rate`, `traffic`, `timestamp`.
- The FastAPI backend reads local Splunk settings from the repository `.env` file and exposes a probe at `/health/splunk`.
- The next pipeline routes are available at `/pipeline/run`, `/alerts/recent`, `/signals/recent`, `/feedback`, `/ws/alerts`, and `/ws/signals`.
- Feedback embeddings are now stored in PostgreSQL with the `vector` extension, and similar feedback can be queried through `/feedback/similar?query=...`.