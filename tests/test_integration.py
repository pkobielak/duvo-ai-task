from __future__ import annotations

import json
import time
import urllib.error
import urllib.request

import pytest

try:
    import docker

    _client: "docker.DockerClient | None" = docker.from_env()
    _client.ping()
    _docker_available = True
except Exception:
    _client = None
    _docker_available = False

from orchestrator.docker_runner import DockerSandboxRunner, DockerSpec
from orchestrator.jobs import Job
from orchestrator.sandbox import Sandbox

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(not _docker_available, reason="docker daemon not reachable"),
]


def _wait_for_200(url: str, timeout: float) -> None:
    deadline = time.time() + timeout
    last_err: Exception | None = None
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=3.0) as resp:
                assert resp.status == 200
                return
        except (urllib.error.URLError, ConnectionError, AssertionError) as e:
            last_err = e
            time.sleep(0.3)
    raise AssertionError(f"{url} never responded 200: {last_err}")


def _cleanup(sandbox: Sandbox) -> None:
    assert _client is not None
    try:
        _client.containers.get(sandbox.container_id).remove(force=True)
    except Exception:
        pass


def test_http_sandbox_runs_real_nginx_container():
    assert _client is not None
    runner = DockerSandboxRunner(
        DockerSpec(image="nginx:alpine", container_port=80),
        client=_client,
    )
    sandbox = runner.start(Job.create("http"))
    try:
        assert sandbox.url.startswith("http://127.0.0.1:")
        _wait_for_200(sandbox.url, timeout=10.0)
    finally:
        _cleanup(sandbox)


def test_browser_sandbox_exposes_cdp():
    assert _client is not None
    runner = DockerSandboxRunner(
        DockerSpec(
            image="chromedp/headless-shell",
            container_port=9222,
            extra_run_kwargs={"shm_size": "2g"},
        ),
        client=_client,
    )
    sandbox = runner.start(Job.create("browser"))
    try:
        # chromedp/headless-shell exposes CDP HTTP on 9222.
        # /json/version returns JSON including a webSocketDebuggerUrl.
        version_url = f"{sandbox.url}/json/version"
        deadline = time.time() + 60.0  # image pull + cold start can be slow
        last_err: Exception | None = None
        payload: dict | None = None
        while time.time() < deadline:
            try:
                with urllib.request.urlopen(version_url, timeout=3.0) as resp:
                    payload = json.loads(resp.read())
                    break
            except (urllib.error.URLError, ConnectionError, json.JSONDecodeError) as e:
                last_err = e
                time.sleep(0.5)
        assert payload is not None, f"CDP never responded: {last_err}"
        assert "webSocketDebuggerUrl" in payload
        assert payload["webSocketDebuggerUrl"].startswith("ws://")
    finally:
        _cleanup(sandbox)
