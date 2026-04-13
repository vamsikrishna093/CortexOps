from __future__ import annotations

from langchain_core.messages import HumanMessage
from langchain_ollama import ChatOllama
from pydantic import BaseModel

from .models import AlertRecord, LLMInsight


class InsightPayload(BaseModel):
    summary: str
    root_cause: str
    action: str


class InsightGenerator:
    def __init__(
        self,
        base_url: str,
        model: str,
        timeout_seconds: float = 120.0,
        temperature: float = 0.1,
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
        self.structured_llm = self.llm.with_structured_output(InsightPayload)

    def summarize(self, alert: AlertRecord) -> LLMInsight:
        prompt = self._build_prompt(alert)

        try:
            payload = self.structured_llm.invoke([HumanMessage(content=prompt)])
            summary = payload.summary.strip()
            root_cause = payload.root_cause.strip()
            action = self._normalize_action(payload.action.strip())
            if summary and root_cause:
                return LLMInsight(summary=summary, root_cause=root_cause, action=action)
        except Exception:
            pass

        return self._fallback_summary(alert)

    def _build_prompt(self, alert: AlertRecord) -> str:
        metrics = alert.metrics
        detector_lines = []
        for detector in alert.detectors:
            detector_lines.append(
                {
                    "detector": detector.detector,
                    "metric": detector.metric,
                    "current_value": detector.current_value,
                    "baseline_value": detector.baseline_value,
                    "threshold_value": detector.threshold_value,
                    "score": detector.score,
                    "message": detector.message,
                }
            )

        return (
            "You are an AIOps incident summarizer for an operations backend. "
            "Return concise operational analysis. "
            "Action must be one of: scale_up, optimize_storage, investigate_network, observe. "
            "Keep the summary and root cause concise and operations-focused. "
            f"Alert payload: {{'service': '{alert.service}', 'severity': '{alert.severity}', 'timestamp': '{metrics.timestamp.isoformat()}', 'latency': {metrics.latency}, 'error_rate': {metrics.error_rate}, 'traffic': {metrics.traffic}, 'detectors': {detector_lines}}}"
        )

    def _normalize_action(self, action: str) -> str:
        normalized = action.lower().strip().replace("-", "_").replace(" ", "_")
        allowed_actions = {
            "scale_up",
            "optimize_storage",
            "investigate_network",
            "observe",
        }
        if normalized in allowed_actions:
            return normalized
        return "observe"

    def _fallback_summary(self, alert: AlertRecord) -> LLMInsight:
        metrics = alert.metrics
        triggered_metrics = {item.metric for item in alert.detectors}

        if "error_rate" in triggered_metrics:
            root_cause = f"{alert.service} is showing elevated failures that likely originate from a network or downstream dependency issue."
            action = "investigate_network"
        elif "traffic" in triggered_metrics and "latency" in triggered_metrics:
            root_cause = f"{alert.service} is under increased load and compute capacity is likely saturated."
            action = "scale_up"
        elif "latency" in triggered_metrics:
            root_cause = f"{alert.service} latency is elevated without a matching error spike, suggesting storage or application contention."
            action = "optimize_storage"
        else:
            root_cause = f"{alert.service} shows anomalous behavior that needs operator review."
            action = "observe"

        summary = (
            f"{alert.service} generated a {alert.severity} alert at {metrics.timestamp.isoformat()} "
            f"with latency {metrics.latency:.2f} ms, error rate {metrics.error_rate:.4f}, and traffic {metrics.traffic}."
        )

        return LLMInsight(summary=summary, root_cause=root_cause, action=action)