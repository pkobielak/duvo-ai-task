from __future__ import annotations

import logging
import threading
from datetime import datetime, timedelta, timezone

from .jobs import JobQueue, QueueItem
from .sandbox import SandboxRunner
from .store import SandboxStore

log = logging.getLogger(__name__)


class Consumer:
    def __init__(
        self,
        queue: JobQueue,
        runner: SandboxRunner,
        store: SandboxStore,
        ttl: timedelta | None = None,
        poll_interval: float = 0.2,
    ) -> None:
        self._queue = queue
        self._runner = runner
        self._store = store
        self._ttl = ttl
        self._poll = poll_interval
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="consumer", daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 2.0) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=timeout)

    def _run(self) -> None:
        while not self._stop.is_set():
            item = self._queue.dequeue(timeout=self._poll)
            if item is not None:
                self._handle(item)

    def _handle(self, item: QueueItem) -> None:
        job, fut = item
        log.info("picked up job jobId=%s type=%s", job.job_id, job.type)
        try:
            sandbox = self._runner.start(job)
        except Exception as exc:
            log.exception("failed to start sandbox jobId=%s type=%s", job.job_id, job.type)
            self._store.mark_failed(job.job_id, str(exc))
            if not fut.done():
                fut.set_exception(exc)
            return
        expires_at = datetime.now(timezone.utc) + self._ttl if self._ttl else None
        self._store.mark_running(
            job.job_id, sandbox.container_id, sandbox.url, expires_at=expires_at
        )
        log.info(
            "sandbox running jobId=%s type=%s container=%s url=%s expires_at=%s",
            sandbox.job_id,
            sandbox.type,
            sandbox.container_id[:12],
            sandbox.url,
            expires_at.isoformat() if expires_at else "never",
        )
        if not fut.done():
            fut.set_result(sandbox)
