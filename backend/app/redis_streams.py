from __future__ import annotations

import json
from typing import Any

from redis.asyncio import Redis, from_url
from redis.exceptions import RedisError

from .models import PipelineEvent


class RedisStreamsGateway:
    def __init__(self, redis_url: str, stream_name: str, enabled: bool) -> None:
        self.redis_url = redis_url
        self.stream_name = stream_name
        self.enabled = enabled
        self.client: Redis | None = None
        self.ready = False

    async def connect(self) -> None:
        if not self.enabled:
            self.ready = False
            return
        try:
            self.client = from_url(self.redis_url, decode_responses=True)
            await self.client.ping()
            self.ready = True
        except RedisError:
            self.client = None
            self.ready = False

    async def close(self) -> None:
        if self.client:
            await self.client.aclose()
        self.client = None
        self.ready = False

    async def publish_event(self, event: PipelineEvent) -> str | None:
        if not self.client or not self.ready:
            return None
        payload = {"payload": event.model_dump_json()}
        try:
            return await self.client.xadd(self.stream_name, payload)
        except RedisError:
            self.ready = False
            return None

    async def read_events(self, last_id: str, block_ms: int = 1000, count: int = 10) -> list[tuple[str, dict[str, Any]]]:
        if not self.client or not self.ready:
            return []
        try:
            messages = await self.client.xread({self.stream_name: last_id}, block=block_ms, count=count)
        except RedisError:
            self.ready = False
            return []

        events: list[tuple[str, dict[str, Any]]] = []
        for _, stream_messages in messages:
            for message_id, fields in stream_messages:
                payload = json.loads(fields["payload"])
                events.append((message_id, payload))
        return events