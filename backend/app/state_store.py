from __future__ import annotations

import json
from pathlib import Path
from threading import Lock

from .models import AgentSignal, PipelineEvent, StructuredMetric


class PipelineStateStore:
    def __init__(self, file_path: str, history_limit: int = 20, alert_limit: int = 100) -> None:
        self._path = Path(file_path)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = Lock()
        self._history_limit = history_limit
        self._alert_limit = alert_limit
        if not self._path.exists():
            self._write_state({"history": {}, "last_processed": {}, "alerts": [], "signals": []})

    def _read_state(self) -> dict:
        with self._lock:
            return json.loads(self._path.read_text(encoding="utf-8"))

    def _write_state(self, state: dict) -> None:
        with self._lock:
            self._path.write_text(json.dumps(state, indent=2), encoding="utf-8")

    def get_history(self, service: str) -> list[StructuredMetric]:
        state = self._read_state()
        raw_history = state.get("history", {}).get(service, [])
        return [StructuredMetric.model_validate(item) for item in raw_history]

    def get_last_processed(self, service: str):
        state = self._read_state()
        value = state.get("last_processed", {}).get(service)
        return StructuredMetric.model_validate({
            "service": service,
            "latency": 0.0,
            "error_rate": 0.0,
            "traffic": 0,
            "timestamp": value,
        }).timestamp if value else None

    def is_new_metric(self, metric: StructuredMetric) -> bool:
        last_processed = self.get_last_processed(metric.service)
        if not last_processed:
            return True
        return metric.timestamp > last_processed

    def record_metric(self, metric: StructuredMetric) -> None:
        state = self._read_state()
        history = state.setdefault("history", {}).setdefault(metric.service, [])
        history.append(metric.model_dump(mode="json"))
        state["history"][metric.service] = history[-self._history_limit :]
        state.setdefault("last_processed", {})[metric.service] = metric.timestamp.isoformat()
        self._write_state(state)

    def add_alert(self, event: PipelineEvent) -> None:
        state = self._read_state()
        alerts = state.setdefault("alerts", [])
        alerts.append(event.model_dump(mode="json"))
        state["alerts"] = alerts[-self._alert_limit :]
        self._write_state(state)

    def add_signal(self, signal: AgentSignal) -> None:
        state = self._read_state()
        signals = state.setdefault("signals", [])
        signals.append(signal.model_dump(mode="json"))
        state["signals"] = signals[-self._alert_limit * 10 :]
        self._write_state(state)

    def get_recent_alerts(self, limit: int = 20) -> list[PipelineEvent]:
        state = self._read_state()
        raw_alerts = state.get("alerts", [])[-limit:]
        return [PipelineEvent.model_validate(item) for item in reversed(raw_alerts)]

    def get_recent_signals(self, limit: int = 50) -> list[AgentSignal]:
        state = self._read_state()
        raw_signals = state.get("signals", [])[-limit:]
        return [AgentSignal.model_validate(item) for item in raw_signals]