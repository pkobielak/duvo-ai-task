from __future__ import annotations

import logging
import threading
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Literal

log = logging.getLogger(__name__)

SandboxStatus = Literal["queued", "running", "failed", "terminated"]


@dataclass(frozen=True)
class SandboxRecord:
    job_id: str
    type: str
    status: SandboxStatus
    created_at: datetime
    started_at: datetime | None = None
    terminated_at: datetime | None = None
    expires_at: datetime | None = None
    container_id: str | None = None
    url: str | None = None
    error: str | None = None


def _now() -> datetime:
    return datetime.now(timezone.utc)


class SandboxStore:
    def __init__(self) -> None:
        self._records: dict[str, SandboxRecord] = {}
        self._lock = threading.Lock()

    def add_queued(self, job_id: str, type: str) -> SandboxRecord:
        record = SandboxRecord(
            job_id=job_id, type=type, status="queued", created_at=_now()
        )
        with self._lock:
            self._records[job_id] = record
        return record

    def mark_running(
        self,
        job_id: str,
        container_id: str,
        url: str,
        expires_at: datetime | None = None,
    ) -> SandboxRecord | None:
        changes: dict = {
            "status": "running",
            "started_at": _now(),
            "container_id": container_id,
            "url": url,
        }
        if expires_at is not None:
            changes["expires_at"] = expires_at
        return self._replace(job_id, **changes)

    def mark_failed(self, job_id: str, error: str) -> SandboxRecord | None:
        return self._replace(
            job_id, status="failed", terminated_at=_now(), error=error
        )

    def mark_terminated(self, job_id: str) -> SandboxRecord | None:
        return self._replace(job_id, status="terminated", terminated_at=_now())

    def get(self, job_id: str) -> SandboxRecord | None:
        with self._lock:
            return self._records.get(job_id)

    def list(self) -> list[SandboxRecord]:
        with self._lock:
            return sorted(
                self._records.values(), key=lambda r: r.created_at, reverse=True
            )

    def counts(self) -> dict[SandboxStatus, int]:
        with self._lock:
            out: dict[SandboxStatus, int] = {
                "queued": 0,
                "running": 0,
                "failed": 0,
                "terminated": 0,
            }
            for r in self._records.values():
                out[r.status] += 1
            return out

    def _replace(self, job_id: str, **changes) -> SandboxRecord | None:
        with self._lock:
            current = self._records.get(job_id)
            if current is None:
                log.warning("store: no record for jobId=%s; skipping update", job_id)
                return None
            updated = replace(current, **changes)
            self._records[job_id] = updated
            return updated
