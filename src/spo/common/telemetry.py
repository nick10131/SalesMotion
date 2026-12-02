"""OpenTelemetry tracing + Prometheus metrics.

Traces go to the OTel collector (-> Tempo) when SPO_OTEL_ENDPOINT is set. Trace context is propagated
across HTTP (agent calls), Kafka headers (events/signals) and Temporal (TracingInterceptor), so one
CRM event can be followed from webhook to the last executed play step.
"""
from __future__ import annotations

import logging
from contextlib import contextmanager
from typing import Any, Iterator

from opentelemetry import propagate, trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from prometheus_client import Counter, Gauge, Histogram

log = logging.getLogger("spo")
_configured = False


def setup_telemetry(service_name: str, otel_endpoint: str | None = None) -> None:
    global _configured
    if _configured:
        return
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
    if otel_endpoint:
        from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter

        provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=otel_endpoint, insecure=True)))
    trace.set_tracer_provider(provider)
    _configured = True


def tracer(name: str = "spo") -> trace.Tracer:
    return trace.get_tracer(name)


@contextmanager
def span(name: str, **attrs: Any) -> Iterator[trace.Span]:
    with tracer().start_as_current_span(name) as sp:
        for k, v in attrs.items():
            if v is not None:
                sp.set_attribute(k, v if isinstance(v, (str, int, float, bool)) else str(v))
        yield sp


def current_trace_id() -> str | None:
    ctx = trace.get_current_span().get_span_context()
    return format(ctx.trace_id, "032x") if ctx.is_valid else None


def inject_headers(carrier: dict[str, str] | None = None) -> dict[str, str]:
    carrier = carrier or {}
    propagate.inject(carrier)
    return carrier


def extract_context(carrier: dict[str, str]):
    return propagate.extract(carrier)


# Prometheus metrics
SIGNALS_DETECTED = Counter("spo_signals_detected_total", "Signals detected", ["type"])
EVENTS_INGESTED = Counter("spo_crm_events_ingested_total", "CRM events ingested", ["type"])
EVENTS_DEDUPED = Counter("spo_events_deduplicated_total", "Duplicate events/signals dropped", ["stage"])
RECOMMENDATIONS = Counter("spo_recommendations_total", "Recommendations produced", ["decision", "mode"])
CONFIDENCE = Histogram("spo_recommendation_confidence", "Composite confidence score",
                       buckets=[0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0])
GROUNDEDNESS = Histogram("spo_groundedness_ratio", "Share of claims supported by evidence",
                         buckets=[0.0, 0.25, 0.5, 0.75, 0.9, 1.0])
GUARDRAIL_HITS = Counter("spo_guardrail_hits_total", "Guardrail triggers", ["kind"])
SCHEMA_FAILURES = Counter("spo_schema_validation_failures_total", "LLM outputs failing schema", ["stage"])
LLM_LATENCY = Histogram("spo_llm_latency_seconds", "LLM call latency", ["provider"])
LLM_TOKENS = Counter("spo_llm_tokens_total", "LLM tokens", ["provider", "kind"])
AGENT_LATENCY = Histogram("spo_agent_latency_seconds", "End-to-end agent latency")
EXECUTIONS = Counter("spo_executions_total", "Play executions by terminal status", ["status"])
EXECUTIONS_ACTIVE = Gauge("spo_executions_active", "Executions currently running or awaiting approval")
APPROVAL_LATENCY = Histogram("spo_approval_latency_seconds", "Time from request to human decision",
                             buckets=[60, 300, 900, 3600, 4 * 3600, 24 * 3600, 48 * 3600])
STEP_EXECUTIONS = Counter("spo_step_executions_total", "Play step executions", ["action", "status"])
ADAPTATIONS = Counter("spo_workflow_adaptations_total", "Adaptive workflow directives applied", ["directive"])
EVAL_SCORE = Gauge("spo_eval_metric", "Last golden-dataset eval metric", ["metric"])
