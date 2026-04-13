from __future__ import annotations

from collections.abc import Callable

from .langgraph_workflow import AlertWorkflow
from .llm_service import InsightGenerator
from .models import AgentSignal, PipelineEvent, PipelineRunResult
from .normalization import normalize_splunk_results
from .orchestrator import ActionOrchestrator
from .redis_streams import RedisStreamsGateway
from .splunk_client import SplunkConfig, fetch_latest_results, get_latest_sid
from .state_store import PipelineStateStore
from .threshold_engine import ThresholdEngine


class AIOpsPipeline:
    def __init__(
        self,
        splunk_config: SplunkConfig,
        default_search_name: str,
        state_store: PipelineStateStore,
        threshold_engine: ThresholdEngine,
        insight_generator: InsightGenerator,
        orchestrator: ActionOrchestrator,
        redis_gateway: RedisStreamsGateway,
        workflow_signal_callback: Callable[[AgentSignal], None] | None = None,
    ) -> None:
        self.splunk_config = splunk_config
        self.default_search_name = default_search_name
        self.state_store = state_store
        self.threshold_engine = threshold_engine
        self.insight_generator = insight_generator
        self.orchestrator = orchestrator
        self.redis_gateway = redis_gateway
        self.workflow = AlertWorkflow(
            insight_generator,
            orchestrator,
            signal_callback=workflow_signal_callback,
        )

    async def process_saved_search(self, search_name: str | None = None) -> PipelineRunResult:
        resolved_search = search_name or self.default_search_name
        sid = get_latest_sid(resolved_search, config=self.splunk_config)
        rows = fetch_latest_results(resolved_search, config=self.splunk_config)
        metrics = normalize_splunk_results(rows)
        new_metrics = [metric for metric in metrics if self.state_store.is_new_metric(metric)]

        alerts: list[PipelineEvent] = []
        for metric in new_metrics:
            history = self.state_store.get_history(metric.service)
            detectors = self.threshold_engine.evaluate(metric, history)
            self.state_store.record_metric(metric)
            if not detectors:
                continue

            alert = self.threshold_engine.build_alert(metric, detectors)
            event = self.workflow.invoke(resolved_search, sid, alert)
            stream_id = await self.redis_gateway.publish_event(event)
            if stream_id:
                event.stream_id = stream_id
            self.state_store.add_alert(event)
            alerts.append(event)

        return PipelineRunResult(
            search_name=resolved_search,
            sid=sid,
            processed_metrics=len(new_metrics),
            alert_count=len(alerts),
            alerts=alerts,
        )