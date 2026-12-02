"""Domain contracts shared by every service. These are the schemas the agent output is validated against."""
from __future__ import annotations

import uuid
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator, model_validator


def _id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


# CRM events
class CrmEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: _id("evt"))
    source: str = "crm"
    type: str  # opportunity.updated | contact.updated | activity.logged | email.replied | usage.reported ...
    account_id: str
    opportunity_id: str | None = None
    occurred_at: datetime = Field(default_factory=utcnow)
    payload: dict[str, Any] = Field(default_factory=dict)


# Signals
class SignalType(str, Enum):
    STALLED_DEAL = "stalled_deal"
    CHAMPION_LEFT = "champion_left"
    COMPETITOR_MENTIONED = "competitor_mentioned"
    USAGE_DROP = "usage_drop"
    RENEWAL_APPROACHING = "renewal_approaching"
    PRICING_OBJECTION = "pricing_objection"
    EXPANSION_OPPORTUNITY = "expansion_opportunity"


class Evidence(BaseModel):
    evidence_id: str = Field(default_factory=lambda: _id("ev"))
    source: str  # crm_event | mcp:<tool>
    kind: str
    text: str
    ref: str | None = None
    trusted: bool = False  # free text from CRM (notes, emails) is untrusted by default


class Signal(BaseModel):
    signal_id: str = Field(default_factory=lambda: _id("sig"))
    type: SignalType
    account_id: str
    opportunity_id: str | None = None
    severity: float = Field(ge=0, le=1)
    evidence: list[Evidence] = Field(default_factory=list)
    detected_at: datetime = Field(default_factory=utcnow)
    dedupe_key: str
    source_event_id: str | None = None


# Plays
class ActionType(str, Enum):
    SEND_EMAIL = "send_email"          # drafted, sent by rep after review
    CREATE_TASK = "create_task"
    SCHEDULE_MEETING = "schedule_meeting"
    NOTIFY_SLACK = "notify_slack"
    UPDATE_OPPORTUNITY = "update_opportunity"
    OFFER_DISCOUNT = "offer_discount"  # always high-risk


HIGH_RISK_ACTIONS = {ActionType.OFFER_DISCOUNT, ActionType.UPDATE_OPPORTUNITY}


class PlayStep(BaseModel):
    step_id: str
    action: ActionType
    owner_role: str = "account_executive"
    instruction: str = Field(min_length=5, max_length=1000)
    wait_hours_after: float = Field(default=0, ge=0, le=24 * 30)
    skip_if_events: list[str] = Field(default_factory=list)  # e.g. ["email.replied"]
    params: dict[str, Any] = Field(default_factory=dict)


class PlayStatus(str, Enum):
    DRAFT = "draft"
    PUBLISHED = "published"
    DEPRECATED = "deprecated"


class Play(BaseModel):
    play_id: str
    version: int = 1
    name: str
    description: str
    trigger_signals: list[SignalType]
    segments: list[str] = Field(default_factory=lambda: ["smb", "mid_market", "enterprise"])
    stages: list[str] = Field(default_factory=list)  # empty => any stage
    steps: list[PlayStep] = Field(min_length=1, max_length=12)
    status: PlayStatus = PlayStatus.PUBLISHED

    @model_validator(mode="after")
    def _unique_steps(self) -> "Play":
        ids = [s.step_id for s in self.steps]
        if len(ids) != len(set(ids)):
            raise ValueError("step_id values must be unique within a play")
        return self

    def search_text(self) -> str:
        steps = " ".join(f"{s.action.value} {s.instruction}" for s in self.steps)
        sigs = " ".join(s.value.replace("_", " ") for s in self.trigger_signals)
        return f"{self.name}. {self.description}. Triggers: {sigs}. Steps: {steps}"


# Agent output
class Claim(BaseModel):
    text: str = Field(min_length=3, max_length=500)
    evidence_ids: list[str] = Field(min_length=1)


class Recommendation(BaseModel):
    """Structured output the LLM must produce. Validated, then grounded, then scored."""

    mode: Literal["existing", "generated", "none"]
    play_id: str | None = None
    play_version: int | None = None
    generated_play: Play | None = None
    rationale: str = Field(min_length=10, max_length=2000)
    claims: list[Claim] = Field(default_factory=list, max_length=12)
    personalization: dict[str, str] = Field(default_factory=dict)  # step_id -> tailored message/instruction
    risks: list[str] = Field(default_factory=list)
    self_confidence: float = Field(ge=0, le=1)

    @model_validator(mode="after")
    def _mode_consistency(self) -> "Recommendation":
        if self.mode == "existing" and not self.play_id:
            raise ValueError("mode=existing requires play_id")
        if self.mode == "generated" and self.generated_play is None:
            raise ValueError("mode=generated requires generated_play")
        if self.mode == "none" and (self.play_id or self.generated_play):
            raise ValueError("mode=none must not reference a play")
        return self

    @field_validator("personalization")
    @classmethod
    def _bounded(cls, v: dict[str, str]) -> dict[str, str]:
        for k, text in v.items():
            if len(text) > 2000:
                raise ValueError(f"personalization for {k} too long")
        return v


Decision = Literal["auto_execute", "require_approval", "reject"]


class GuardrailReport(BaseModel):
    injection_detected: bool = False
    injection_score: float = 0.0
    flagged_evidence_ids: list[str] = Field(default_factory=list)
    output_violations: list[str] = Field(default_factory=list)
    reasons: list[str] = Field(default_factory=list)


class GroundingReport(BaseModel):
    total_claims: int = 0
    supported_claims: int = 0
    unsupported: list[str] = Field(default_factory=list)
    groundedness: float = 0.0


class ConfidenceBreakdown(BaseModel):
    retrieval: float
    grounding: float
    signal_strength: float
    model_self: float
    penalties: dict[str, float] = Field(default_factory=dict)
    score: float


class RetrievedPlay(BaseModel):
    play_id: str
    version: int
    name: str
    score: float
    trigger_match: bool


class RecommendationResult(BaseModel):
    recommendation_id: str = Field(default_factory=lambda: _id("rec"))
    signal_id: str
    recommendation: Recommendation
    resolved_play: Play | None = None  # the play that would execute (existing or generated), personalization applied
    decision: Decision
    decision_reasons: list[str] = Field(default_factory=list)
    confidence: ConfidenceBreakdown
    grounding: GroundingReport
    guardrails: GuardrailReport
    candidates: list[RetrievedPlay] = Field(default_factory=list)
    schema_repairs: int = 0
    opportunity_stage: str | None = None
    trace_id: str | None = None
    created_at: datetime = Field(default_factory=utcnow)


# Approvals / executions
class ApprovalDecision(BaseModel):
    approver: str
    approved: bool
    comment: str | None = None
    edited_steps: list[PlayStep] | None = None  # reviewer may edit the plan before approving


class ReplanRequest(BaseModel):
    execution_id: str
    play: Play
    completed_step_ids: list[str]
    trigger_event: CrmEvent


class ReplanResponse(BaseModel):
    steps: list[PlayStep]
    rationale: str
    requires_approval: bool
