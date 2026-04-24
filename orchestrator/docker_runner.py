from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import docker
from docker import DockerClient

from .jobs import Job
from .sandbox import Sandbox


@dataclass(frozen=True)
class DockerSpec:
    image: str
    container_port: int
    command: list[str] | None = None
    extra_run_kwargs: dict[str, Any] = field(default_factory=dict)


class DockerSandboxRunner:
    def __init__(self, spec: DockerSpec, client: DockerClient | None = None) -> None:
        self._spec = spec
        self._client = client or docker.from_env()

    def start(self, job: Job) -> Sandbox:
        port_key = f"{self._spec.container_port}/tcp"
        container = self._client.containers.run(
            image=self._spec.image,
            command=self._spec.command,
            detach=True,
            ports={port_key: None},
            labels={
                "orchestrator.job_id": job.job_id,
                "orchestrator.type": job.type,
            },
            **self._spec.extra_run_kwargs,
        )
        container.reload()
        host_port = container.attrs["NetworkSettings"]["Ports"][port_key][0]["HostPort"]
        return Sandbox(
            job_id=job.job_id,
            type=job.type,
            container_id=container.id,
            url=f"http://127.0.0.1:{host_port}",
        )
