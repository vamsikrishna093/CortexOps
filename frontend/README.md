# Cortex Frontend

React dashboard for the Cortex AIOps backend.

## Run locally

1. Copy `.env.example` to `.env` if you want to override API endpoints.
2. Install dependencies with `npm install`.
3. Start the UI with `npm run dev`.

## Run with Dockerized Node

If Node.js or npm is not installed locally, use the official Node image:

1. Pull the image:
	`docker pull node:20-alpine`
2. Install dependencies:
	`docker run --rm -v "D:\Learning\CodeHub\Cortex\frontend:/app" -w /app node:20-alpine npm install`
3. Build the app:
	`docker run --rm -v "D:\Learning\CodeHub\Cortex\frontend:/app" -w /app node:20-alpine npm run build`
4. Start the dev server:
	`docker run --rm -p 5173:5173 -v "D:\Learning\CodeHub\Cortex\frontend:/app" -w /app node:20-alpine npm run dev -- --host 0.0.0.0`

## Run with Docker Compose

If you want the frontend to run as a named service instead of an ad hoc container:

1. Start the FastAPI backend locally on port `8001`.
2. From the repository root, run:
	`docker compose up -d frontend`
3. Open `http://127.0.0.1:5173`.

The compose service points the browser app at `127.0.0.1:8001`, because Splunk Web already uses port `8000` in this stack.

The app expects the FastAPI backend to be available at `http://127.0.0.1:8001` and subscribes to:

- `/signals/recent`
- `/alerts/recent`
- `/ws/signals`
- `/ws/alerts`

Use the `Trigger pipeline` button to call `/pipeline/run` from the UI.