# LangGraph Workflow

## Purpose

This document captures the current LangGraph execution flow implemented in `backend/app/langgraph_workflow.py`.

The workflow is invoked only after a threshold-triggered alert is created. Its job is to transform that alert into:

- an LLM-generated explanation
- an LLM-selected route decision
- a specialist agent outcome
- a final pipeline event

## Workflow Diagram

```mermaid
flowchart TD
    Start([Start]) --> Summarize[Summarize Agent\nOllama llama3.2]
    Summarize --> Orchestrator[Orchestrator Agent]
    Orchestrator -->|network| Network[Network Agent]
    Orchestrator -->|compute| Compute[Compute Agent]
    Orchestrator -->|storage| Storage[Storage Agent]
    Network --> Build[Build Pipeline Event]
    Compute --> Build
    Storage --> Build
    Build --> End([End])
```

## State Model

The graph works on a typed state object with these fields:

- `search_name`
- `sid`
- `alert`
- `insight`
- `route_key`
- `orchestrated_action`
- `event`

## Node Responsibilities

### Summarize Agent

- Input:
  - `alert`
- Output:
  - `insight`
- Implementation:
  - calls `InsightGenerator.summarize()`
- Emits runtime signals:
  - `started`
  - `completed`

### Orchestrator Agent

- Input:
  - `alert`
  - `insight`
- Output:
  - `route_key`
  - `orchestrated_action`
- Implementation:
  - calls `ActionOrchestrator.orchestrate()`
- Emits runtime signals:
  - `started`
  - `completed`

### Specialist Agents

Possible nodes:

- `network_agent`
- `compute_agent`
- `storage_agent`

Responsibility:

- accept the orchestrator decision
- finalize the routed agent/action pair
- preserve orchestrator rationale in the final action reason

Each specialist emits a `completed` runtime signal.

### Build Pipeline Event

- Input:
  - `search_name`
  - `sid`
  - `alert`
  - `insight`
  - `orchestrated_action`
- Output:
  - `event`

This node builds the final `PipelineEvent` object emitted downstream.

## Signal Emission

The workflow emits runtime signals for UI visibility.

Signal examples:

- pipeline accepted alert
- summarize agent started
- summarize agent completed
- orchestrator started
- orchestrator selected specialist
- specialist accepted decision
- final event built

These signals are used by:

- `/signals/recent`
- `/ws/signals`

## Route Semantics

The orchestrator returns one of these route keys:

- `network`
- `compute`
- `storage`

The selected route determines which specialist node executes next.

## Current Execution Characteristics

- deterministic graph shape
- dynamic branch chosen by orchestrator
- LLM summarization and orchestration
- specialist nodes are currently thin execution-confirmation nodes
- final event is published after graph completion

## Relationship To The Rest Of The System

The LangGraph workflow sits between threshold detection and event publication:

1. threshold engine creates alert
2. LangGraph enriches and routes it
3. pipeline publishes resulting event to Redis
4. websocket clients observe both alert and signal output