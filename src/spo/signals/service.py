"""Signal ingestor service.

POST /webhooks/crm  (HMAC-SHA256 signed)  -> topic crm.events
consumer(crm.events, group=signal-detector) -> rules -> dedupe (DB unique key) -> topic sales.signals
"""
from __future__ import annotations

import hashlib
import hmac
import logging

from fastapi import FastAPI, Header, HTTPException, Request
from sqlalchemy.exc import IntegrityError

from spo.common.bus import EventBus, build_bus
from spo.common.db import Database, ProcessedEventRow, SignalRow, get_db
from spo.common.schemas import CrmEvent
from spo.common.telemetry import EVENTS_DEDUPED, EVENTS_INGESTED, SIGNALS_DETECTED, setup_telemetry, span
from spo.config import Settings, get_settings
from spo.signals.rules import detect

log = logging.getLogger("spo.signals")


def sign(body: bytes, secret: str) -> str:
    return hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


class SignalDetector:
    CONSUMER = "signal-detector"

    def __init__(self, db: Database, bus: EventBus, settings: Settings):
        self.db, self.bus, self.settings = db, bus, settings

    async def handle_event(self, raw: dict) -> int:
        event = CrmEvent.model_validate(raw)
        with span("signals.detect", event_type=event.type, account_id=event.account_id):
            # idempotency: at-least-once delivery from Kafka must not create duplicate signals
            try:
                async with self.db.sessionmaker() as s, s.begin():
                    s.add(ProcessedEventRow(consumer=self.CONSUMER, event_id=event.event_id))
            except IntegrityError:
                EVENTS_DEDUPED.labels("event").inc()
                return 0
            emitted = 0
            for sig in detect(event):
                try:
                    async with self.db.sessionmaker() as s, s.begin():
                        s.add(SignalRow(signal_id=sig.signal_id, type=sig.type.value, account_id=sig.account_id,
                                        opportunity_id=sig.opportunity_id, dedupe_key=sig.dedupe_key,
                                        body=sig.model_dump(mode="json")))
                except IntegrityError:
                    EVENTS_DEDUPED.labels("signal").inc()
                    continue
                SIGNALS_DETECTED.labels(sig.type.value).inc()
                await self.bus.publish(self.settings.topic_signals, sig.account_id, sig.model_dump(mode="json"))
                emitted += 1
            return emitted


def create_app(settings: Settings | None = None, db: Database | None = None, bus: EventBus | None = None,
               manage_lifecycle: bool = True) -> FastAPI:
    settings = settings or get_settings()
    db = db or get_db(settings.database_url)
    bus = bus or build_bus(settings)
    detector = SignalDetector(db, bus, settings)

    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await db.create_all()
        bus.subscribe(settings.topic_crm_events, SignalDetector.CONSUMER, detector.handle_event)
        await bus.start()
        yield
        await bus.stop()

    app = FastAPI(title="SPO Signal Ingestor", lifespan=lifespan if manage_lifecycle else None)
    app.state.detector = detector

    @app.post("/webhooks/crm", status_code=202)
    async def crm_webhook(request: Request, x_signature: str = Header(default="")):
        body = await request.body()
        if not hmac.compare_digest(sign(body, settings.webhook_secret), x_signature):
            raise HTTPException(401, "invalid signature")
        event = CrmEvent.model_validate_json(body)
        EVENTS_INGESTED.labels(event.type).inc()
        with span("webhook.crm", event_type=event.type):
            await bus.publish(settings.topic_crm_events, event.account_id, event.model_dump(mode="json"))
        return {"accepted": event.event_id}

    @app.get("/healthz")
    async def healthz():
        return {"ok": True}

    _mount_metrics(app)
    return app


def _mount_metrics(app: FastAPI) -> None:
    from prometheus_client import make_asgi_app

    app.mount("/metrics", make_asgi_app())


def main() -> None:
    import os

    import uvicorn
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

    s = get_settings()
    setup_telemetry("signal-ingestor", s.otel_endpoint)
    app = create_app(s)
    FastAPIInstrumentor.instrument_app(app)
    uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("PORT", "8000")))
