from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from pydantic import BaseModel, Field


class StructuredMetric(BaseModel):
    service: str
    latency: float
    error_rate: float
    traffic: int
    timestamp: datetime


class DetectorResult(BaseModel):
    detector: str
    metric: str
    triggered: bool
    current_value: float
    baseline_value: float | None = None
    threshold_value: float | None = None
    score: float | None = None
    message: str


class AlertRecord(BaseModel):
    service: str
    severity: str
    timestamp: datetime
    metrics: StructuredMetric
    detectors: list[DetectorResult]


class LLMInsight(BaseModel):
    summary: str
    root_cause: str
    action: str


class OrchestratedAction(BaseModel):
    agent: str
    action: str
    reason: str


class AgentSignal(BaseModel):
    event_type: str = "aiops.agent_signal"
    source: str = "langgraph"
    search_name: str
    sid: str
    service: str
    severity: str
    node: str
    agent: str
    stage: str
    message: str
    details: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class PipelineEvent(BaseModel):
    event_type: str = "aiops.alert"
    source: str = "splunk"
    search_name: str
    sid: str
    alert: AlertRecord
    insight: LLMInsight
    orchestrated_action: OrchestratedAction
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    stream_id: str | None = None


class PipelineRunResult(BaseModel):
    search_name: str
    sid: str
    processed_metrics: int
    alert_count: int
    alerts: list[PipelineEvent]


class FeedbackSubmission(BaseModel):
    service: str
    action_taken: str
    llm_summary: str
    root_cause: str | None = None
    operator_feedback: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


class FeedbackRecord(BaseModel):
    id: int
    service: str
    action_taken: str
    llm_summary: str
    root_cause: str | None = None
    operator_feedback: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)
    embedding: list[float] = Field(default_factory=list)
    created_at: datetime


class FeedbackMatch(BaseModel):
    feedback_id: int
    service: str
    action_taken: str
    llm_summary: str
    root_cause: str | None = None
    operator_feedback: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)
    similarity_score: float
    created_at: datetime


class ComponentStatus(BaseModel):
    redis: str
    postgres: str


class HealthResponse(BaseModel):
    status: str
    environment: str
    components: ComponentStatus


class SplunkProbeResponse(BaseModel):
    search_name: str
    sid: str
    result_count: int
    results: list[dict[str, Any]]