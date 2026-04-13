from __future__ import annotations

from statistics import mean

from .models import AlertRecord, DetectorResult, StructuredMetric


class ThresholdEngine:
    def __init__(
        self,
        threshold_multiplier: float,
        latency_p95_multiplier: float,
        latency_abs_threshold: float,
        error_rate_abs_threshold: float,
        zscore_threshold: float,
    ) -> None:
        self.threshold_multiplier = threshold_multiplier
        self.latency_p95_multiplier = latency_p95_multiplier
        self.latency_abs_threshold = latency_abs_threshold
        self.error_rate_abs_threshold = error_rate_abs_threshold
        self.zscore_threshold = zscore_threshold

    def evaluate(self, metric: StructuredMetric, history: list[StructuredMetric]) -> list[DetectorResult]:
        detectors: list[DetectorResult] = []
        latency_history = [item.latency for item in history]
        error_history = [item.error_rate for item in history]
        traffic_history = [item.traffic for item in history]

        detectors.extend(self._moving_average_checks(metric, latency_history, error_history, traffic_history))
        detectors.extend(self._percentile_checks(metric, latency_history))
        detectors.extend(self._zscore_checks(metric, latency_history, error_history, traffic_history))

        if metric.error_rate >= self.error_rate_abs_threshold:
            detectors.append(
                DetectorResult(
                    detector="absolute_threshold",
                    metric="error_rate",
                    triggered=True,
                    current_value=metric.error_rate,
                    threshold_value=self.error_rate_abs_threshold,
                    message="Error rate exceeded the absolute threshold.",
                )
            )

        if metric.latency >= self.latency_abs_threshold:
            detectors.append(
                DetectorResult(
                    detector="absolute_threshold",
                    metric="latency",
                    triggered=True,
                    current_value=metric.latency,
                    threshold_value=self.latency_abs_threshold,
                    message="Latency exceeded the absolute threshold.",
                )
            )

        return detectors

    def build_alert(self, metric: StructuredMetric, detectors: list[DetectorResult]) -> AlertRecord:
        severity = "warning"
        if any(item.metric == "error_rate" and item.current_value >= 0.08 for item in detectors):
            severity = "critical"
        elif len(detectors) >= 3 or any(item.metric == "latency" and item.current_value >= 400 for item in detectors):
            severity = "high"

        return AlertRecord(
            service=metric.service,
            severity=severity,
            timestamp=metric.timestamp,
            metrics=metric,
            detectors=detectors,
        )

    def _moving_average_checks(
        self,
        metric: StructuredMetric,
        latency_history: list[float],
        error_history: list[float],
        traffic_history: list[int],
    ) -> list[DetectorResult]:
        detectors: list[DetectorResult] = []
        comparisons = [
            ("latency", metric.latency, latency_history),
            ("error_rate", metric.error_rate, error_history),
            ("traffic", float(metric.traffic), [float(item) for item in traffic_history]),
        ]
        for metric_name, current_value, history in comparisons:
            if not history:
                continue
            baseline = mean(history)
            threshold_value = baseline * self.threshold_multiplier
            if baseline > 0 and current_value > threshold_value:
                detectors.append(
                    DetectorResult(
                        detector="moving_average",
                        metric=metric_name,
                        triggered=True,
                        current_value=current_value,
                        baseline_value=baseline,
                        threshold_value=threshold_value,
                        message=f"{metric_name} is above the moving average threshold.",
                    )
                )
        return detectors

    def _percentile_checks(self, metric: StructuredMetric, latency_history: list[float]) -> list[DetectorResult]:
        if not latency_history:
            return []
        ordered = sorted(latency_history)
        index = max(0, min(len(ordered) - 1, int(round(0.95 * (len(ordered) - 1)))))
        p95 = ordered[index]
        threshold_value = p95 * self.latency_p95_multiplier
        if metric.latency > threshold_value:
            return [
                DetectorResult(
                    detector="p95",
                    metric="latency",
                    triggered=True,
                    current_value=metric.latency,
                    baseline_value=p95,
                    threshold_value=threshold_value,
                    message="Latency exceeded the P95-derived threshold.",
                )
            ]
        return []

    def _zscore_checks(
        self,
        metric: StructuredMetric,
        latency_history: list[float],
        error_history: list[float],
        traffic_history: list[int],
    ) -> list[DetectorResult]:
        detectors: list[DetectorResult] = []
        comparisons = [
            ("latency", metric.latency, latency_history),
            ("error_rate", metric.error_rate, error_history),
            ("traffic", float(metric.traffic), [float(item) for item in traffic_history]),
        ]
        for metric_name, current_value, history in comparisons:
            if len(history) < 3:
                continue
            baseline = mean(history)
            variance = sum((item - baseline) ** 2 for item in history) / len(history)
            stddev = variance ** 0.5
            if stddev == 0:
                continue
            score = (current_value - baseline) / stddev
            if score >= self.zscore_threshold:
                detectors.append(
                    DetectorResult(
                        detector="zscore",
                        metric=metric_name,
                        triggered=True,
                        current_value=current_value,
                        baseline_value=baseline,
                        threshold_value=self.zscore_threshold,
                        score=score,
                        message=f"{metric_name} exceeded the z-score threshold.",
                    )
                )
        return detectors