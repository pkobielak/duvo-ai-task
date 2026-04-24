from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from .jobs import Job


@dataclass(frozen=True)
class Sandbox:
    job_id: str
    type: str
    container_id: str
    url: str


class SandboxRunner(Protocol):
    def start(self, job: Job) -> Sandbox: ...
