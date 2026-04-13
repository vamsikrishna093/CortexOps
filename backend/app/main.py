from __future__ import annotations

import asyncio
import warnings
from collections import deque
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from urllib3.exceptions import InsecureRequestWarning

from .config import Settings, get_settings
from .feedback_store import FeedbackRepository
from .llm_service import InsightGenerator
from .models import AgentSignal, FeedbackMatch, FeedbackRecord, FeedbackSubmission, HealthResponse, SplunkProbeResponse
from .orchestrator import ActionOrchestrator
from .pipeline import AIOpsPipeline
from .redis_streams import RedisStreamsGateway
from .state_store import PipelineStateStore
from .splunk_client import SplunkClientError, fetch_latest_results, get_latest_sid
from .threshold_engine import ThresholdEngine
from .vector_store import OllamaVectorStore


settings = get_settings()


class WebSocketHub:
    def __init__(self) -> None:
        self.connections: set[WebSocket] = set()

    async def connect(self, websocket: WebSocket) -> None:
        await websocket.accept()
        self.connections.add(websocket)

    def disconnect(self, websocket: WebSocket) -> None:
        self.connections.discard(websocket)

    async def broadcast(self, payload: dict[str, Any]) -> None:
        stale: list[WebSocket] = []
        for connection in self.connections:
            try:
                await connection.send_json(payload)
            except RuntimeError:
                stale.append(connection)
        for connection in stale:
            self.disconnect(connection)


class AgentSignalHub:
    def __init__(self, state_store: PipelineStateStore, history_limit: int = 200) -> None:
        self.connections: set[WebSocket] = set()
        self.history: deque[AgentSignal] = deque(maxlen=history_limit)
        self.state_store = state_store
        persisted_signals = self.state_store.get_recent_signals(history_limit)
        if persisted_signals:
            self.history.extend(persisted_signals)
        else:
            self.history.extend(self._synthesize_signals_from_alerts(history_limit))

    async def connect(self, websocket: WebSocket) -> None:
        await websocket.accept()
        self.connections.add(websocket)

    def disconnect(self, websocket: WebSocket) -> None:
        self.connections.discard(websocket)

    async def broadcast(self, signal: AgentSignal) -> None:
        payload = signal.model_dump(mode="json")
        stale: list[WebSocket] = []
        for connection in self.connections:
            try:
                await connection.send_json(payload)
            except RuntimeError:
                stale.append(connection)
        for connection in stale:
            self.disconnect(connection)

    def emit(self, signal: AgentSignal) -> None:
        self.history.append(signal)
        self.state_store.add_signal(signal)
        if not self.connections:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        loop.create_task(self.broadcast(signal))

    def get_recent(self, limit: int = 50) -> list[AgentSignal]:
        return list(self.history)[-limit:]

    def _synthesize_signals_from_alerts(self, history_limit: int) -> list[AgentSignal]:
        synthesized: list[AgentSignal] = []
        recent_alerts = reversed(self.state_store.get_recent_alerts(limit=max(1, history_limit // 4)))
        for event in recent_alerts:
            route_key = self._route_key_for_agent(event.orchestrated_action.agent)
            synthesized.extend(
                [
                    AgentSignal(
                        search_name=event.search_name,
                        sid=event.sid,
                        service=event.alert.service,
                        severity=event.alert.severity,
                        node="summarize_alert",
                        agent="Summarize Agent",
                        stage="completed",
                        message="Summarize Agent produced the LLM summary.",
                        details={
                            "summary": event.insight.summary,
                            "root_cause": event.insight.root_cause,
                            "recommended_action": event.insight.action,
                        },
                        created_at=event.created_at,
                    ),
                    AgentSignal(
                        search_name=event.search_name,
                        sid=event.sid,
                        service=event.alert.service,
                        severity=event.alert.severity,
                        node="orchestrator_agent",
                        agent="Orchestrator Agent",
                        stage="completed",
                        message="Orchestrator Agent selected the next specialist.",
                        details={
                            "route_key": route_key,
                            "agent": event.orchestrated_action.agent,
                            "action": event.orchestrated_action.action,
                            "reason": event.orchestrated_action.reason,
                        },
                        created_at=event.created_at,
                    ),
                    AgentSignal(
                        search_name=event.search_name,
                        sid=event.sid,
                        service=event.alert.service,
                        severity=event.alert.severity,
                        node=f"{route_key}_agent",
                        agent=event.orchestrated_action.agent,
                        stage="completed",
                        message=f"{event.orchestrated_action.agent} accepted the orchestrator decision.",
                        details={
                            "action": event.orchestrated_action.action,
                            "reason": event.orchestrated_action.reason,
                        },
                        created_at=event.created_at,
                    ),
                    AgentSignal(
                        search_name=event.search_name,
                        sid=event.sid,
                        service=event.alert.service,
                        severity=event.alert.severity,
                        node="build_event",
                        agent="Pipeline",
                        stage="completed",
                        message="Pipeline built the final alert event.",
                        details={
                            "final_agent": event.orchestrated_action.agent,
                            "final_action": event.orchestrated_action.action,
                        },
                        created_at=event.created_at,
                    ),
                ]
            )
        return synthesized[-history_limit:]

    def _route_key_for_agent(self, agent_name: str) -> str:
        normalized = agent_name.strip().lower()
        if normalized.startswith("network"):
            return "network"
        if normalized.startswith("storage"):
            return "storage"
        return "compute"


state_store = PipelineStateStore(settings.state_file_path, history_limit=settings.history_window_size)
threshold_engine = ThresholdEngine(
    threshold_multiplier=settings.threshold_multiplier,
    latency_p95_multiplier=settings.latency_p95_multiplier,
    latency_abs_threshold=settings.latency_abs_threshold,
    error_rate_abs_threshold=settings.error_rate_abs_threshold,
    zscore_threshold=settings.zscore_threshold,
)
redis_gateway = RedisStreamsGateway(settings.redis_url, settings.redis_stream_name, settings.redis_enabled)
vector_store = OllamaVectorStore(
    base_url=settings.ollama_base_url,
    model=settings.ollama_embedding_model,
    timeout_seconds=settings.ollama_embedding_timeout_seconds,
)
feedback_repository = FeedbackRepository(settings.postgres_url, settings.feedback_db_enabled, vector_store)
agent_signal_hub = AgentSignalHub(state_store)
pipeline_service = AIOpsPipeline(
    splunk_config=settings.to_splunk_config(),
    default_search_name=settings.splunk_default_saved_search,
    state_store=state_store,
    threshold_engine=threshold_engine,
    insight_generator=InsightGenerator(
        base_url=settings.ollama_base_url,
        model=settings.ollama_model,
        timeout_seconds=settings.ollama_timeout_seconds,
        temperature=settings.ollama_temperature,
    ),
    orchestrator=ActionOrchestrator(
        base_url=settings.ollama_base_url,
        model=settings.ollama_orchestrator_model,
        timeout_seconds=settings.ollama_orchestrator_timeout_seconds,
        temperature=settings.ollama_orchestrator_temperature,
    ),
    redis_gateway=redis_gateway,
    workflow_signal_callback=agent_signal_hub.emit,
)
websocket_hub = WebSocketHub()


async def redis_fanout_loop() -> None:
    last_id = "$"
    while True:
        events = await redis_gateway.read_events(last_id)
        for message_id, payload in events:
            last_id = message_id
            await websocket_hub.broadcast(payload)
        await asyncio.sleep(0.2)


async def background_poll_loop() -> None:
    while True:
        try:
            await pipeline_service.process_saved_search()
        except SplunkClientError:
            pass
        await asyncio.sleep(settings.aiops_poll_interval_seconds)


@asynccontextmanager
async def lifespan(_: FastAPI):
    if not settings.splunk_verify_ssl:
        warnings.simplefilter("ignore", InsecureRequestWarning)

    await redis_gateway.connect()
    feedback_repository.initialize()

    fanout_task = asyncio.create_task(redis_fanout_loop()) if redis_gateway.ready else None
    poll_task = (
        asyncio.create_task(background_poll_loop())
        if settings.aiops_background_polling
        else None
    )

    try:
        yield
    finally:
        for task in [fanout_task, poll_task]:
            if task:
                task.cancel()
        await redis_gateway.close()


app = FastAPI(title=settings.app_name, lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.get_frontend_allowed_origins(),
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health", response_model=HealthResponse)
def health() -> HealthResponse:
    redis_status = "up" if redis_gateway.ready else "down"
    postgres_status = "up" if feedback_repository.ready else "down"
    return HealthResponse(
        status="ok",
        environment=settings.app_env,
        components={"redis": redis_status, "postgres": postgres_status},
    )


@app.get("/health/splunk", response_model=SplunkProbeResponse)
def health_splunk(
    search_name: str | None = None,
) -> SplunkProbeResponse:
    resolved_search_name = search_name or settings.splunk_default_saved_search

    try:
        splunk_config = settings.to_splunk_config()
        sid = get_latest_sid(resolved_search_name, config=splunk_config)
        results = fetch_latest_results(resolved_search_name, config=splunk_config)
    except SplunkClientError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc

    return SplunkProbeResponse(
        search_name=resolved_search_name,
        sid=sid,
        result_count=len(results),
        results=results,
    )


@app.post("/pipeline/run")
async def run_pipeline(search_name: str | None = None):
    try:
        return await pipeline_service.process_saved_search(search_name)
    except SplunkClientError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@app.get("/alerts/recent")
def recent_alerts(limit: int = 20):
    return state_store.get_recent_alerts(limit)


@app.get("/signals/recent", response_model=list[AgentSignal])
def recent_signals(limit: int = 50) -> list[AgentSignal]:
    return agent_signal_hub.get_recent(limit)


@app.post("/feedback", response_model=FeedbackRecord)
def create_feedback(submission: FeedbackSubmission) -> FeedbackRecord:
    try:
        return feedback_repository.save_feedback(submission)
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@app.get("/feedback/similar", response_model=list[FeedbackMatch])
def similar_feedback(query: str, limit: int | None = None) -> list[FeedbackMatch]:
    try:
        return feedback_repository.find_similar_feedback(
            query,
            limit=limit or settings.vector_search_match_limit,
        )
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@app.websocket("/ws/alerts")
async def alerts_websocket(websocket: WebSocket) -> None:
    await websocket_hub.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        websocket_hub.disconnect(websocket)


@app.websocket("/ws/signals")
async def signals_websocket(websocket: WebSocket) -> None:
    await agent_signal_hub.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        agent_signal_hub.disconnect(websocket)