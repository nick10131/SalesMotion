"""Signal detection rules: CRM event -> zero or more sales signals.

Rules are deterministic and cheap (no LLM) so detection is fast, explainable and replayable. Each signal
carries the evidence that triggered it; the agent later grounds every claim in this evidence.
"""
from __future__ import annotations

import re
from typing import Callable

from spo.common.schemas import CrmEvent, Evidence, Signal, SignalType

STALL_THRESHOLD_DAYS = {"discovery": 21, "evaluation": 21, "proposal": 21, "negotiation": 21}
COMPETITORS = ("globex", "hooli", "vandelay")
PRICING_PATTERNS = re.compile(r"\b(too expensive|over budget|budget cycle|pricing|price is|discount|cheaper)\b", re.I)
EXPANSION_PATTERNS = re.compile(r"\b(more seats|additional seats|new (plants?|sites?|teams?|regions?)|expand)\b", re.I)
CHAMPION_ROLES = {"champion", "economic_buyer"}

Rule = Callable[[CrmEvent], Signal | None]


def _bucket(event: CrmEvent, days: int) -> str:
    return str(event.occurred_at.toordinal() // days)


def _ev(event: CrmEvent, kind: str, text: str, trusted: bool) -> Evidence:
    return Evidence(source="crm_event", kind=kind, text=text, ref=event.event_id, trusted=trusted)


def stalled_deal(e: CrmEvent) -> Signal | None:
    if e.type != "opportunity.updated":
        return None
    stage, days = e.payload.get("stage"), int(e.payload.get("days_in_stage", 0))
    limit = STALL_THRESHOLD_DAYS.get(stage or "")
    if limit is None or days < limit:
        return None
    sev = min(1.0, 0.5 + (days - limit) / (2 * limit))
    return Signal(type=SignalType.STALLED_DEAL, account_id=e.account_id, opportunity_id=e.opportunity_id,
                  severity=round(sev, 2), source_event_id=e.event_id,
                  dedupe_key=f"stalled:{e.opportunity_id}:{_bucket(e, 7)}",
                  evidence=[_ev(e, "stage_age", f"Opportunity has been in {stage} stage for {days} days "
                                               f"(threshold {limit}).", True)])


def champion_left(e: CrmEvent) -> Signal | None:
    if e.type != "contact.updated" or e.payload.get("status") != "left_company":
        return None
    if e.payload.get("role") not in CHAMPION_ROLES:
        return None
    name, role = e.payload.get("name", "A contact"), e.payload.get("role")
    return Signal(type=SignalType.CHAMPION_LEFT, account_id=e.account_id, opportunity_id=e.opportunity_id,
                  severity=0.9 if role == "champion" else 0.8, source_event_id=e.event_id,
                  dedupe_key=f"champion_left:{e.account_id}:{e.payload.get('contact_id')}",
                  evidence=[_ev(e, "contact_change", f"{name} ({role}) has left the company.", True)])


def _activity_text(e: CrmEvent) -> str | None:
    if e.type not in ("activity.logged", "email.received"):
        return None
    return str(e.payload.get("note") or e.payload.get("body") or "")


def competitor_mentioned(e: CrmEvent) -> Signal | None:
    text = _activity_text(e)
    if not text:
        return None
    hits = [c for c in COMPETITORS if re.search(rf"\b{c}\b", text, re.I)]
    if not hits:
        return None
    return Signal(type=SignalType.COMPETITOR_MENTIONED, account_id=e.account_id, opportunity_id=e.opportunity_id,
                  severity=0.75, source_event_id=e.event_id,
                  dedupe_key=f"competitor:{e.account_id}:{','.join(sorted(hits))}:{_bucket(e, 14)}",
                  evidence=[_ev(e, "activity_note", text, False)])


def pricing_objection(e: CrmEvent) -> Signal | None:
    text = _activity_text(e)
    if not text or not PRICING_PATTERNS.search(text):
        return None
    return Signal(type=SignalType.PRICING_OBJECTION, account_id=e.account_id, opportunity_id=e.opportunity_id,
                  severity=0.7, source_event_id=e.event_id,
                  dedupe_key=f"pricing:{e.opportunity_id or e.account_id}:{_bucket(e, 7)}",
                  evidence=[_ev(e, "activity_note", text, False)])


def expansion_intent(e: CrmEvent) -> Signal | None:
    if e.type == "usage.reported" and float(e.payload.get("seat_utilization", 0)) >= 0.9:
        util = float(e.payload["seat_utilization"])
        return Signal(type=SignalType.EXPANSION_OPPORTUNITY, account_id=e.account_id,
                      opportunity_id=e.opportunity_id, severity=round(min(1.0, util), 2), source_event_id=e.event_id,
                      dedupe_key=f"expansion:{e.account_id}:{_bucket(e, 30)}",
                      evidence=[_ev(e, "usage", f"Seat utilisation is {util:.0%}.", True)])
    text = _activity_text(e)
    if text and EXPANSION_PATTERNS.search(text):
        return Signal(type=SignalType.EXPANSION_OPPORTUNITY, account_id=e.account_id,
                      opportunity_id=e.opportunity_id, severity=0.65, source_event_id=e.event_id,
                      dedupe_key=f"expansion:{e.account_id}:{_bucket(e, 30)}",
                      evidence=[_ev(e, "activity_note", text, False)])
    return None


def usage_drop(e: CrmEvent) -> Signal | None:
    if e.type != "usage.reported":
        return None
    change = float(e.payload.get("wau_change_pct", 0))
    if change > -30:
        return None
    return Signal(type=SignalType.USAGE_DROP, account_id=e.account_id, opportunity_id=e.opportunity_id,
                  severity=round(min(1.0, abs(change) / 60), 2), source_event_id=e.event_id,
                  dedupe_key=f"usage_drop:{e.account_id}:{_bucket(e, 14)}",
                  evidence=[_ev(e, "usage", f"Weekly active users changed by {change:.0f}% week over week.", True)])


def renewal_approaching(e: CrmEvent) -> Signal | None:
    if e.type != "opportunity.updated" or e.payload.get("type") != "renewal":
        return None
    days = e.payload.get("days_to_renewal")
    if days is None or int(days) > 90:
        return None
    return Signal(type=SignalType.RENEWAL_APPROACHING, account_id=e.account_id, opportunity_id=e.opportunity_id,
                  severity=round(min(1.0, 0.5 + (90 - int(days)) / 180), 2), source_event_id=e.event_id,
                  dedupe_key=f"renewal:{e.opportunity_id}:{_bucket(e, 30)}",
                  evidence=[_ev(e, "renewal_window", f"Renewal is due in {days} days.", True)])


RULES: list[Rule] = [stalled_deal, champion_left, competitor_mentioned, pricing_objection, expansion_intent,
                     usage_drop, renewal_approaching]


def detect(event: CrmEvent) -> list[Signal]:
    out = []
    for rule in RULES:
        sig = rule(event)
        if sig is not None:
            out.append(sig)
    return out
