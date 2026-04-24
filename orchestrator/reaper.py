from __future__ import annotations

import logging
import threading
from datetime import datetime, timezone
from typing import Protocol

from .store import SandboxRecord, SandboxStore

log = logging.getLogger(__name__)


class SandboxLifecycle(Protocol):
    def destroy(self, container_id: str) -> None: ...
    def is_running(self, container_id: str) -> bool: ...


class Reaper:
    def __init__(
        self,
        store: SandboxStore,
        lifecycle: SandboxLifecycle,
        poll_interval: float = 10.0,
    ) -> None:
        self._store = store
        self._lifecycle = lifecycle
        self._poll = poll_interval
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="reaper", daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 2.0) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=timeout)

    def _run(self) -> None:
        # wait(timeout) returns True if stopped, False on timeout: loop until stopped.
        while not self._stop.wait(self._poll):
            try:
                self.tick()
            except Exception:
                log.exception("reaper: tick failed")

    def tick(self, now: datetime | None = None) -> None:
        current = now or datetime.now(timezone.utc)
        for record in self._store.list():
            if record.status != "running":
                continue
            if record.expires_at is not None and current >= record.expires_at:
                self._expire(record)
            elif record.container_id and not self._lifecycle.is_running(record.container_id):
                log.warning(
                    "reaper: container died jobId=%s container=%s",
                    record.job_id,
                    record.container_id[:12],
                )
                self._store.mark_failed(record.job_id, "container exited unexpectedly")

    def _expire(self, record: SandboxRecord) -> None:
        log.info(
            "reaper: TTL expired jobId=%s container=%s",
            record.job_id,
            record.container_id[:12] if record.container_id else "?",
        )
        if record.container_id:
            try:
                self._lifecycle.destroy(record.container_id)
            except Exception:
                log.exception("reaper: destroy failed jobId=%s", record.job_id)
        self._store.mark_terminated(record.job_id)
