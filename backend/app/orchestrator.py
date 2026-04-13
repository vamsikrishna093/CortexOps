from __future__ import annotations

from langchain_core.messages import HumanMessage
from langchain_ollama import ChatOllama
from pydantic import BaseModel

from .models import AlertRecord, LLMInsight, OrchestratedAction


class OrchestratorPayload(BaseModel):
    route_key: str
    action: str
    reason: str


class ActionOrchestrator:
    def __init__(
        self,
        base_url: str,
        model: str,
        timeout_seconds: float = 120.0,
        temperature: float = 0.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.timeout_seconds = timeout_seconds
        self.temperature = temperature
        self.llm = ChatOllama(
            model=self.model,
            base_url=self.base_url,
            temperature=self.temperature,
            timeout=self.timeout_seconds,
        )
        self.structured_llm = self.llm.with_structured_output(OrchestratorPayload)

    def orchestrate(self, alert: AlertRecord, insight: LLMInsight) -> tuple[str, OrchestratedAction]:
        prompt = self._build_prompt(alert, insight)

        try:
            payload = self.structured_llm.invoke([HumanMessage(content=prompt)])
            route_key = self._normalize_route_key(payload.route_key)
            action = self._normalize_action(payload.action, route_key)
            reason = payload.reason.strip() or self._fallback_reason(route_key)
            return route_key, OrchestratedAction(
                agent=self._agent_name(route_key),
                action=action,
                reason=reason,
            )
        except Exception:
            return self._fallback_orchestrate(alert, insight)

    def route_key(self, alert: AlertRecord, insight: LLMInsight) -> str:
        return self.orchestrate(alert, insight)[0]

    def route(self, alert: AlertRecord, insight: LLMInsight) -> OrchestratedAction:
        return self.orchestrate(alert, insight)[1]

    def _build_prompt(self, alert: AlertRecord, insight: LLMInsight) -> str:
        metric = alert.metrics
        detector_summary = [
            {
                "detector": item.detector,
                "metric": item.metric,
                "value": item.current_value,
                "threshold": item.threshold_value,
                "score": item.score,
                "message": item.message,
            }
            for item in alert.detectors
        ]
        return (
            "You are an AIOps orchestrator agent. "
            "Decide which specialist agent should handle the incident. "
            "Return only structured data with route_key, action, and reason. "
            "route_key must be one of: network, compute, storage. "
            "action must be one of: investigate_network, scale_up, optimize_storage, observe. "
            f"Alert service={alert.service}, severity={alert.severity}, latency={metric.latency}, "
            f"error_rate={metric.error_rate}, traffic={metric.traffic}, timestamp={metric.timestamp.isoformat()}, "
            f"llm_summary={insight.summary!r}, llm_root_cause={insight.root_cause!r}, llm_action={insight.action!r}, "
            f"detectors={detector_summary!r}."
        )

    def _fallback_orchestrate(self, alert: AlertRecord, insight: LLMInsight) -> tuple[str, OrchestratedAction]:
        route_key = self._fallback_route_key(alert, insight)
        return route_key, OrchestratedAction(
            agent=self._agent_name(route_key),
            action=self._default_action_for_route(route_key),
            reason=self._fallback_reason(route_key),
        )

    def _fallback_route_key(self, alert: AlertRecord, insight: LLMInsight) -> str:
        if insight.action == "investigate_network" or alert.metrics.error_rate >= 0.05:
            return "network"

        if insight.action == "scale_up" or alert.metrics.traffic >= 1500:
            return "compute"

        return "storage"

    def _normalize_route_key(self, route_key: str) -> str:
        normalized = route_key.lower().strip().replace("-", "_").replace(" ", "_")
        if normalized in {"network", "compute", "storage"}:
            return normalized
        return "storage"

    def _normalize_action(self, action: str, route_key: str) -> str:
        normalized = action.lower().strip().replace("-", "_").replace(" ", "_")
        valid_actions_for_route = {
            "network": {"investigate_network", "observe"},
            "compute": {"scale_up", "observe"},
            "storage": {"optimize_storage", "observe"},
        }
        if normalized in valid_actions_for_route[route_key]:
            return normalized
        return self._default_action_for_route(route_key)

    def _default_action_for_route(self, route_key: str) -> str:
        return {
            "network": "investigate_network",
            "compute": "scale_up",
            "storage": "optimize_storage",
        }[route_key]

    def _agent_name(self, route_key: str) -> str:
        return {
            "network": "Network Agent",
            "compute": "Compute Agent",
            "storage": "Storage Agent",
        }[route_key]

    def _fallback_reason(self, route_key: str) -> str:
        return {
            "network": "The incident shows failure patterns consistent with network or dependency disruption.",
            "compute": "The incident suggests workload pressure that should be handled by compute scaling or capacity control.",
            "storage": "The incident is dominated by latency and should be handled by storage or performance optimization.",
        }[route_key]