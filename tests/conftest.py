from __future__ import annotations

import itertools
from dataclasses import dataclass, field

from orchestrator.jobs import Job
from orchestrator.registry import RegistryRunner
from orchestrator.sandbox import Sandbox, SandboxRunner


@dataclass
class FakeRunner:
    started: list[Sandbox] = field(default_factory=list)
    fail: bool = False
    _ids: "itertools.count[int]" = field(default_factory=lambda: itertools.count(1))

    def start(self, job: Job) -> Sandbox:
        if self.fail:
            raise RuntimeError("boom")
        port = 30000 + next(self._ids)
        sb = Sandbox(
            job_id=job.job_id,
            type=job.type,
            container_id=f"deadbeef{port:05d}",
            url=f"http://127.0.0.1:{port}",
        )
        self.started.append(sb)
        return sb


def make_registry(
    runner: SandboxRunner, types: tuple[str, ...] = ("http",)
) -> RegistryRunner:
    return RegistryRunner({t: runner for t in types})
