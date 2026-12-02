"""Event bus abstraction: Kafka (aiokafka) in deployment, in-memory for local dev and tests.

Messages are JSON with a stable key (account_id) so all events for an account land on one partition
and are consumed in order. Trace context travels in Kafka headers.
"""
from __future__ import annotations

import asyncio
import json
import logging
from typing import Any, Awaitable, Callable, Protocol

from opentelemetry import context as otel_context

from spo.common.telemetry import extract_context, inject_headers

log = logging.getLogger("spo.bus")
Handler = Callable[[dict[str, Any]], Awaitable[None]]


class EventBus(Protocol):
    async def start(self) -> None: ...
    async def stop(self) -> None: ...
    async def publish(self, topic: str, key: str, value: dict[str, Any]) -> None: ...
    def subscribe(self, topic: str, group: str, handler: Handler) -> None: ...


class InMemoryBus:
    """Ordered per-topic queues with one consumer task per subscription. Good enough for dev/tests."""

    def __init__(self) -> None:
        self._subs: dict[str, list[tuple[str, Handler, asyncio.Queue]]] = {}
        self._tasks: list[asyncio.Task] = []
        self.published: list[tuple[str, dict[str, Any]]] = []

    def subscribe(self, topic: str, group: str, handler: Handler) -> None:
        self._subs.setdefault(topic, []).append((group, handler, asyncio.Queue()))

    async def start(self) -> None:
        for topic, subs in self._subs.items():
            for group, handler, q in subs:
                self._tasks.append(asyncio.create_task(self._consume(topic, group, handler, q)))

    async def _consume(self, topic: str, group: str, handler: Handler, q: asyncio.Queue) -> None:
        while True:
            headers, value = await q.get()
            token = otel_context.attach(extract_context(headers))
            try:
                await handler(value)
            except Exception:  # noqa: BLE001
                log.exception("handler failed topic=%s group=%s", topic, group)
            finally:
                otel_context.detach(token)
                q.task_done()

    async def publish(self, topic: str, key: str, value: dict[str, Any]) -> None:
        self.published.append((topic, value))
        headers = inject_headers()
        for _, _, q in self._subs.get(topic, []):
            await q.put((headers, json.loads(json.dumps(value, default=str))))

    async def drain(self) -> None:
        """Wait until every queue is empty (tests)."""
        queues = [q for subs in self._subs.values() for _, _, q in subs]
        for _ in range(50):  # handlers may publish further messages; repeat until quiescent
            await asyncio.gather(*(q.join() for q in queues))
            await asyncio.sleep(0)
            if all(getattr(q, "_unfinished_tasks", 0) == 0 for q in queues):
                return

    async def stop(self) -> None:
        for t in self._tasks:
            t.cancel()
        self._tasks.clear()


class KafkaBus:
    """aiokafka-backed bus with manual commits after successful handling and a DLQ for poison messages."""

    def __init__(self, bootstrap: str, dlq_topic: str, max_attempts: int = 3) -> None:
        self.bootstrap = bootstrap
        self.dlq_topic = dlq_topic
        self.max_attempts = max_attempts
        self._subs: list[tuple[str, str, Handler]] = []
        self._producer = None
        self._consumers: list[Any] = []
        self._tasks: list[asyncio.Task] = []

    def subscribe(self, topic: str, group: str, handler: Handler) -> None:
        self._subs.append((topic, group, handler))

    async def start(self) -> None:
        from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

        self._producer = AIOKafkaProducer(bootstrap_servers=self.bootstrap, acks="all", enable_idempotence=True)
        await self._producer.start()
        for topic, group, handler in self._subs:
            c = AIOKafkaConsumer(topic, bootstrap_servers=self.bootstrap, group_id=group,
                                 enable_auto_commit=False, auto_offset_reset="earliest")
            await c.start()
            self._consumers.append(c)
            self._tasks.append(asyncio.create_task(self._consume(c, topic, handler)))

    async def _consume(self, consumer: Any, topic: str, handler: Handler) -> None:
        async for msg in consumer:
            headers = {k: v.decode() for k, v in (msg.headers or [])}
            value = json.loads(msg.value)
            token = otel_context.attach(extract_context(headers))
            try:
                for attempt in range(1, self.max_attempts + 1):
                    try:
                        await handler(value)
                        break
                    except Exception as exc:  # noqa: BLE001
                        log.warning("handler error topic=%s attempt=%d err=%s", topic, attempt, exc)
                        if attempt == self.max_attempts:
                            await self.publish(self.dlq_topic, msg.key.decode() if msg.key else "",
                                               {"topic": topic, "value": value, "error": str(exc)})
                        else:
                            await asyncio.sleep(0.5 * 2**attempt)
                await consumer.commit()
            finally:
                otel_context.detach(token)

    async def publish(self, topic: str, key: str, value: dict[str, Any]) -> None:
        assert self._producer is not None, "bus not started"
        headers = [(k, v.encode()) for k, v in inject_headers().items()]
        await self._producer.send_and_wait(topic, json.dumps(value, default=str).encode(), key=key.encode(),
                                           headers=headers)

    async def stop(self) -> None:
        for t in self._tasks:
            t.cancel()
        for c in self._consumers:
            await c.stop()
        if self._producer:
            await self._producer.stop()


def build_bus(settings) -> EventBus:
    if settings.bus_backend == "kafka":
        return KafkaBus(settings.kafka_bootstrap, settings.topic_dlq)
    return InMemoryBus()
