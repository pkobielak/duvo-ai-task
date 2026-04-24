from __future__ import annotations

import logging

from .jobs import Job
from .sandbox import Sandbox, SandboxRunner

log = logging.getLogger(__name__)


class UnknownSandboxTypeError(ValueError):
    def __init__(self, type: str, supported: list[str]) -> None:
        super().__init__(f"unknown sandbox type: {type!r}; supported: {supported}")
        self.type = type
        self.supported = supported


class RegistryRunner:
    def __init__(
        self,
        runners: dict[str, SandboxRunner],
        docker_client=None,
    ) -> None:
        self._runners = dict(runners)
        self._client = docker_client

    def supported_types(self) -> list[str]:
        return sorted(self._runners.keys())

    def start(self, job: Job) -> Sandbox:
        runner = self._runners.get(job.type)
        if runner is None:
            raise UnknownSandboxTypeError(job.type, self.supported_types())
        return runner.start(job)

    def destroy(self, container_id: str) -> None:
        if self._client is None:
            raise RuntimeError("no docker client configured for destroy")
        try:
            container = self._client.containers.get(container_id)
        except Exception as exc:
            log.warning("destroy: container %s not found: %s", container_id, exc)
            return
        container.remove(force=True)

    def is_running(self, container_id: str) -> bool:
        if self._client is None:
            return True  # cannot verify, assume alive
        try:
            container = self._client.containers.get(container_id)
            container.reload()
            return container.status == "running"
        except Exception:
            return False


def default_registry() -> RegistryRunner:
    import docker

    from .docker_runner import DockerSandboxRunner, DockerSpec

    client = docker.from_env()
    return RegistryRunner(
        {
            "http": DockerSandboxRunner(
                DockerSpec(image="nginx:alpine", container_port=80),
                client=client,
            ),
            "browser": DockerSandboxRunner(
                DockerSpec(
                    image="chromedp/headless-shell",
                    container_port=9222,
                    extra_run_kwargs={"shm_size": "2g"},
                ),
                client=client,
            ),
        },
        docker_client=client,
    )
