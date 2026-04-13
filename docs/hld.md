# Cortex AIOps High-Level Design

## Overview

Cortex is an AIOps backend and control surface that consumes scheduled Splunk search results, detects anomalies, routes alerts through a LangGraph workflow backed by local Ollama models, and streams the resulting agent decisions to a React UI.

The system combines:

- Splunk as the telemetry source
- FastAPI as the orchestration and API layer
- LangGraph for agent workflow execution
- Ollama for summarization, orchestration, and embeddings
- Redis Streams for event fanout
- PostgreSQL plus pgvector for feedback memory and similarity search
- React for the live operator control surface

## Goals

- Consume real scheduled search output from Splunk rather than mock data
- Detect meaningful service anomalies before invoking LLM logic
- Use a graph-based execution model to route alerts to the right specialist path
- Show the execution trail live in the UI
- Store operator feedback and retrieve similar prior cases

## HLD Diagram

```mermaid
flowchart LR
    A[Splunk Saved Search Scheduler] --> B[Splunk REST History and Results API]
    B --> C[FastAPI Ingestion and Pipeline Trigger]
    C --> D[Normalization Layer]
    D --> E[Threshold Engine and Dedupe State]
    E --> F[LangGraph Workflow]

    subgraph F1[LangGraph Agents]
      F --> G[Summarize Agent via Ollama llama3.2]
      G --> H[LLM Orchestrator Agent via Ollama]
      H --> I1[Network Agent]
      H --> I2[Compute Agent]
      H --> I3[Storage Agent]
      I1 --> J[Pipeline Event Builder]
      I2 --> J
      I3 --> J
    end

    J --> K[Redis Streams]
    K --> L[WebSocket Fanout]
    L --> M[React Control Surface]

    J --> N[Alert and Signal State Store]
    O[Operator Feedback API] --> P[PostgreSQL]
    O --> Q[Ollama Embeddings]
    Q --> R[pgvector in PostgreSQL]
    R --> S[Similar Feedback Retrieval]
    S --> O

    C --> T[Health and Manual Trigger APIs]
    T --> M
```

## Primary Components

### 1. Splunk Data Source

- Scheduled saved search: `aiops_local_metrics_rollup`
- Access path: Splunk management REST API
- Responsibility:
  - expose latest scheduled SID
  - expose tabular result rows for backend processing

### 2. FastAPI Backend

- Entry point: `backend/app/main.py`
- Responsibility:
  - health probes
  - manual trigger endpoint
  - background polling loop
  - websocket endpoints
  - feedback APIs

### 3. Pipeline Processing

- Core implementation: `backend/app/pipeline.py`
- Responsibility:
  - fetch latest Splunk results
  - normalize data
  - dedupe already-processed metrics
  - evaluate threshold detectors
  - invoke LangGraph for alert workflow execution
  - publish final events to Redis

### 4. LangGraph Workflow

- Implementation: `backend/app/langgraph_workflow.py`
- Responsibility:
  - summarize alert
  - orchestrate specialist route
  - execute one specialist branch
  - build final pipeline event
  - emit runtime signals for UI visibility

### 5. Redis Streams

- Implementation: `backend/app/redis_streams.py`
- Responsibility:
  - publish pipeline events
  - allow fanout to websocket subscribers

Current role: event transport layer, not yet a full task queue.

### 6. Feedback Memory

- Implementation: `backend/app/feedback_store.py`
- Responsibility:
  - store operator feedback
  - generate embeddings through Ollama
  - persist vectors in PostgreSQL with pgvector
  - support similarity search over prior feedback

### 7. React Control Surface

- Implementation: `frontend/src/App.tsx`
- Responsibility:
  - show health state
  - show recent alerts
  - show runtime signals
  - trigger the pipeline manually when needed

## End-to-End Flow

1. Splunk runs the scheduled saved search.
2. FastAPI fetches the latest scheduled SID and associated result rows.
3. Results are normalized into structured metrics.
4. Threshold detectors decide whether an alert should be created.
5. LangGraph executes:
   - Summarize Agent
   - Orchestrator Agent
   - one specialist branch
   - Build Pipeline Event
6. Final event is published to Redis Streams.
7. Redis-backed fanout pushes alerts to websocket clients.
8. React renders the alert and execution state.
9. Operators submit feedback.
10. Feedback is embedded, stored in pgvector, and retrievable through similarity search.

## Persistence Model

### Local state file

Used for:

- metric dedupe
- alert history
- signal history

### PostgreSQL

Used for:

- operator feedback records
- vectorized feedback memory

## Current Constraints

- The backend polling loop runs in-process inside FastAPI.
- Redis is used for streaming events, not distributed job execution.
- Specialist agents are currently lightweight routed branches, not external tool runners.
- The system is local-development oriented, though the architecture can be separated into API and worker roles later.

## Recommended Next Evolution

1. Split polling and agent execution into a dedicated worker service.
2. Promote specialist nodes into tool-using agents.
3. Feed similar historical feedback into the orchestrator prompt.
4. Persist alerts and signals in a database rather than only local JSON state.