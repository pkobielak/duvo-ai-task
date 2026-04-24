from __future__ import annotations

import uuid
from concurrent.futures import Future
from dataclasses import dataclass
from queue import Empty, Queue
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .sandbox import Sandbox


@dataclass(frozen=True)
class Job:
    job_id: str
    type: str

    @classmethod
    def create(cls, type: str) -> "Job":
        return cls(job_id=uuid.uuid4().hex[:8], type=type)


QueueItem = tuple[Job, "Future[Sandbox]"]


class JobQueue:
    def __init__(self) -> None:
        self._q: Queue[QueueItem] = Queue()

    def enqueue(self, job: Job) -> "Future[Sandbox]":
        fut: Future[Sandbox] = Future()
        self._q.put((job, fut))
        return fut

    def dequeue(self, timeout: float | None = None) -> QueueItem | None:
        try:
            return self._q.get(timeout=timeout)
        except Empty:
            return None

    def size(self) -> int:
        return self._q.qsize()
