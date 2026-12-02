"""Tamper-evident audit trail.

Each record stores sha256(prev_hash || canonical_json(record)). Any edit or deletion of a past record
breaks the chain, which `verify_chain` detects. Writers serialise on a Postgres advisory lock (or an
in-process lock for SQLite) so the chain never forks.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import weakref
from datetime import datetime
from typing import Any

from sqlalchemy import select, text

from spo.common.db import AuditEventRow, Database
from spo.common.schemas import utcnow
from spo.common.telemetry import current_trace_id

GENESIS = "0" * 64
_LOCKS: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock]" = weakref.WeakKeyDictionary()
_ADVISORY_KEY = 727_001


def _canonical(actor: str, action: str, entity_type: str, entity_id: str, ts: datetime, data: dict[str, Any]) -> str:
    return json.dumps(
        {"actor": actor, "action": action, "entity_type": entity_type, "entity_id": entity_id,
         "ts": ts.isoformat(), "data": data},
        sort_keys=True, default=str, separators=(",", ":"),
    )


def _hash(prev: str, canonical: str) -> str:
    return hashlib.sha256((prev + canonical).encode()).hexdigest()


class AuditLog:
    def __init__(self, db: Database):
        self.db = db

    async def record(self, *, actor: str, action: str, entity_type: str, entity_id: str,
                     data: dict[str, Any] | None = None, trace_id: str | None = None) -> AuditEventRow:
        data = json.loads(json.dumps(data or {}, default=str))
        loop = asyncio.get_running_loop()
        lock = _LOCKS.setdefault(loop, asyncio.Lock())
        async with lock:
            async with self.db.sessionmaker() as s, s.begin():
                if self.db.is_postgres:
                    await s.execute(text("SELECT pg_advisory_xact_lock(:k)"), {"k": _ADVISORY_KEY})
                last = (await s.execute(select(AuditEventRow).order_by(AuditEventRow.seq.desc()).limit(1))).scalar_one_or_none()
                prev = last.hash if last else GENESIS
                ts = utcnow()
                h = _hash(prev, _canonical(actor, action, entity_type, entity_id, ts, data))
                row = AuditEventRow(ts=ts, actor=actor, action=action, entity_type=entity_type, entity_id=entity_id,
                                    trace_id=trace_id or current_trace_id(), data=data, prev_hash=prev, hash=h)
                s.add(row)
            return row

    async def query(self, entity_id: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        async with self.db.sessionmaker() as s:
            q = select(AuditEventRow).order_by(AuditEventRow.seq.asc())
            if entity_id:
                q = q.where(AuditEventRow.entity_id == entity_id)
            rows = (await s.execute(q.limit(limit))).scalars().all()
            return [
                {"seq": r.seq, "ts": r.ts.isoformat() if r.ts else None, "actor": r.actor, "action": r.action,
                 "entity_type": r.entity_type, "entity_id": r.entity_id, "trace_id": r.trace_id,
                 "data": r.data, "hash": r.hash}
                for r in rows
            ]

    async def verify_chain(self) -> dict[str, Any]:
        async with self.db.sessionmaker() as s:
            rows = (await s.execute(select(AuditEventRow).order_by(AuditEventRow.seq.asc()))).scalars().all()
        prev = GENESIS
        for r in rows:
            ts = r.ts
            if ts is not None and ts.tzinfo is None:  # SQLite drops tz info
                from datetime import timezone
                ts = ts.replace(tzinfo=timezone.utc)
            expected = _hash(prev, _canonical(r.actor, r.action, r.entity_type, r.entity_id, ts, r.data))
            if r.prev_hash != prev or r.hash != expected:
                return {"valid": False, "broken_at_seq": r.seq, "records": len(rows)}
            prev = r.hash
        return {"valid": True, "records": len(rows), "head": prev}
