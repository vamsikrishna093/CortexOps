from __future__ import annotations

from .models import StructuredMetric


def normalize_splunk_results(rows: list[dict[str, object]]) -> list[StructuredMetric]:
    metrics: list[StructuredMetric] = []
    for row in rows:
        metric = StructuredMetric(
            service=str(row["service"]),
            latency=float(row["latency"]),
            error_rate=float(row["error_rate"]),
            traffic=int(float(row["traffic"])),
            timestamp=row["timestamp"],
        )
        metrics.append(metric)

    return sorted(metrics, key=lambda item: (item.timestamp, item.service))