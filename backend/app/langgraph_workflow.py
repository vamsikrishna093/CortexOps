from __future__ import annotations

from collections.abc import Callable
from typing import TypedDict

from langgraph.graph import END, START, StateGraph

from .llm_service import InsightGenerator
from .models import AgentSignal, AlertRecord, LLMInsight, OrchestratedAction, PipelineEvent
from .orchestrator import ActionOrchestrator


class WorkflowState(TypedDict, total=False):
    search_name: str
    sid: str
    alert: AlertRecord
    insight: LLMInsight
    route_key: str
    orchestrated_action: OrchestratedAction
    event: PipelineEvent


class AlertWorkflow:
    def __init__(
        self,
        insight_generator: InsightGenerator,
        orchestrator: ActionOrchestrator,
        signal_callback: Callable[[AgentSignal], None] | None = None,
    ) -> None:
        self.insight_generator = insight_generator
        self.orchestrator = orchestrator
        self.signal_callback = signal_callback
        self.graph = self._build_graph()

    def _build_graph(self):
        graph = StateGraph(WorkflowState)
        graph.add_node("summarize_alert", self._summarize_alert)
        graph.add_node("orchestrator_agent", self._orchestrator_agent)
        graph.add_node("network_agent", self._network_agent)
        graph.add_node("compute_agent", self._compute_agent)
        graph.add_node("storage_agent", self._storage_agent)
        graph.add_node("build_event", self._build_event)

        graph.add_edge(START, "summarize_alert")
        graph.add_edge("summarize_alert", "orchestrator_agent")
        graph.add_conditional_edges(
            "orchestrator_agent",
            self._route_agent,
            {
                "network": "network_agent",
                "compute": "compute_agent",
                "storage": "storage_agent",
            },
        )
        graph.add_edge("network_agent", "build_event")
        graph.add_edge("compute_agent", "build_event")
        graph.add_edge("storage_agent", "build_event")
        graph.add_edge("build_event", END)
        return graph.compile()

    def invoke(self, search_name: str, sid: str, alert: AlertRecord) -> PipelineEvent:
        state: WorkflowState = {
            "search_name": search_name,
            "sid": sid,
            "alert": alert,
        }
        self._emit_signal(
            state,
            node="workflow",
            agent="Pipeline",
            stage="started",
            message="Pipeline accepted a new alert for agent execution.",
            details={
                "service": alert.service,
                "severity": alert.severity,
                "latency": alert.metrics.latency,
                "error_rate": alert.metrics.error_rate,
            },
        )
        result = self.graph.invoke(state)
        return result["event"]

    def _summarize_alert(self, state: WorkflowState) -> WorkflowState:
        alert = state["alert"]
        self._emit_signal(
            state,
            node="summarize_alert",
            agent="Summarize Agent",
            stage="started",
            message="Summarize Agent is generating the alert explanation.",
            details={
                "detector_count": len(alert.detectors),
            },
        )
        insight = self.insight_generator.summarize(alert)
        self._emit_signal(
            state,
            node="summarize_alert",
            agent="Summarize Agent",
            stage="completed",
            message="Summarize Agent produced the LLM summary.",
            details={
                "summary": insight.summary,
                "root_cause": insight.root_cause,
                "recommended_action": insight.action,
            },
        )
        return {"insight": insight}

    def _orchestrator_agent(self, state: WorkflowState) -> WorkflowState:
        self._emit_signal(
            state,
            node="orchestrator_agent",
            agent="Orchestrator Agent",
            stage="started",
            message="Orchestrator Agent is selecting the specialist route.",
            details={
                "summary_action": state["insight"].action,
            },
        )
        route_key, orchestrated_action = self.orchestrator.orchestrate(
            state["alert"], state["insight"]
        )
        self._emit_signal(
            state,
            node="orchestrator_agent",
            agent="Orchestrator Agent",
            stage="completed",
            message="Orchestrator Agent selected the next specialist.",
            details={
                "route_key": route_key,
                "agent": orchestrated_action.agent,
                "action": orchestrated_action.action,
                "reason": orchestrated_action.reason,
            },
        )
        return {
            "route_key": route_key,
            "orchestrated_action": orchestrated_action,
        }

    def _route_agent(self, state: WorkflowState) -> str:
        return state["route_key"]

    def _network_agent(self, state: WorkflowState) -> WorkflowState:
        prior_action = state["orchestrated_action"]
        self._emit_signal(
            state,
            node="network_agent",
            agent="Network Agent",
            stage="completed",
            message="Network Agent accepted the orchestrator decision.",
            details={
                "action": prior_action.action,
                "reason": prior_action.reason,
            },
        )
        return {
            "orchestrated_action": OrchestratedAction(
                agent="Network Agent",
                action=prior_action.action,
                reason=(
                    "Network Agent accepted the orchestrator decision. "
                    f"Orchestrator rationale: {prior_action.reason}"
                ),
            )
        }

    def _compute_agent(self, state: WorkflowState) -> WorkflowState:
        prior_action = state["orchestrated_action"]
        self._emit_signal(
            state,
            node="compute_agent",
            agent="Compute Agent",
            stage="completed",
            message="Compute Agent accepted the orchestrator decision.",
            details={
                "action": prior_action.action,
                "reason": prior_action.reason,
            },
        )
        return {
            "orchestrated_action": OrchestratedAction(
                agent="Compute Agent",
                action=prior_action.action,
                reason=(
                    "Compute Agent accepted the orchestrator decision. "
                    f"Orchestrator rationale: {prior_action.reason}"
                ),
            )
        }

    def _storage_agent(self, state: WorkflowState) -> WorkflowState:
        prior_action = state["orchestrated_action"]
        self._emit_signal(
            state,
            node="storage_agent",
            agent="Storage Agent",
            stage="completed",
            message="Storage Agent accepted the orchestrator decision.",
            details={
                "action": prior_action.action,
                "reason": prior_action.reason,
            },
        )
        return {
            "orchestrated_action": OrchestratedAction(
                agent="Storage Agent",
                action=prior_action.action,
                reason=(
                    "Storage Agent accepted the orchestrator decision. "
                    f"Orchestrator rationale: {prior_action.reason}"
                ),
            )
        }

    def _build_event(self, state: WorkflowState) -> WorkflowState:
        event = PipelineEvent(
            search_name=state["search_name"],
            sid=state["sid"],
            alert=state["alert"],
            insight=state["insight"],
            orchestrated_action=state["orchestrated_action"],
        )
        self._emit_signal(
            state,
            node="build_event",
            agent="Pipeline",
            stage="completed",
            message="Pipeline built the final alert event.",
            details={
                "final_agent": event.orchestrated_action.agent,
                "final_action": event.orchestrated_action.action,
            },
        )
        return {"event": event}

    def _emit_signal(
        self,
        state: WorkflowState,
        node: str,
        agent: str,
        stage: str,
        message: str,
        details: dict[str, str | int | float | bool | None] | None = None,
    ) -> None:
        if not self.signal_callback:
            return

        alert = state["alert"]
        self.signal_callback(
            AgentSignal(
                search_name=state["search_name"],
                sid=state["sid"],
                service=alert.service,
                severity=alert.severity,
                node=node,
                agent=agent,
                stage=stage,
                message=message,
                details=details or {},
            )
        )