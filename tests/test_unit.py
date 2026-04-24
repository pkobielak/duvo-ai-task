from __future__ import annotations

import logging
import threading
from concurrent.futures import TimeoutError as FutureTimeoutError
from datetime import datetime, timedelta, timezone

import pytest

from orchestrator.app import create_app
from orchestrator.consumer import Consumer
from orchestrator.jobs import Job, JobQueue
from orchestrator.reaper import Reaper
from orchestrator.registry import RegistryRunner, UnknownSandboxTypeError
from orchestrator.store import SandboxStore

from .conftest import FakeRunner, make_registry


# ---------- Job + queue ----------


@pytest.mark.unit
def test_job_create_generates_id():
    job = Job.create(type="http")
    assert job.type == "http"
    assert job.job_id


@pytest.mark.unit
def test_queue_enqueue_returns_future_and_is_fifo():
    q = JobQueue()
    a = Job.create("http")
    b = Job.create("http")
    fa = q.enqueue(a)
    fb = q.enqueue(b)
    assert not fa.done() and not fb.done()
    assert q.dequeue(timeout=0.1) == (a, fa)
    assert q.dequeue(timeout=0.1) == (b, fb)
    assert q.dequeue(timeout=0.05) is None


# ---------- Registry ----------


@pytest.mark.unit
def test_registry_dispatches_by_type():
    http_runner, browser_runner = FakeRunner(), FakeRunner()
    reg = RegistryRunner({"http": http_runner, "browser": browser_runner})

    reg.start(Job.create("http"))
    reg.start(Job.create("browser"))
    reg.start(Job.create("browser"))

    assert len(http_runner.started) == 1
    assert len(browser_runner.started) == 2
    assert reg.supported_types() == ["browser", "http"]


@pytest.mark.unit
def test_registry_raises_on_unknown_type():
    reg = RegistryRunner({"http": FakeRunner()})
    with pytest.raises(UnknownSandboxTypeError) as exc_info:
        reg.start(Job.create("nope"))
    assert exc_info.value.type == "nope"
    assert exc_info.value.supported == ["http"]


@pytest.mark.unit
def test_registry_destroy_calls_docker_remove():
    class FakeContainer:
        def __init__(self) -> None:
            self.removed = False

        def remove(self, force: bool = False) -> None:
            self.removed = True

    class FakeDocker:
        def __init__(self) -> None:
            self.container = FakeContainer()
            self.containers = self

        def get(self, container_id: str):
            self.last_lookup = container_id
            return self.container

    client = FakeDocker()
    reg = RegistryRunner({"http": FakeRunner()}, docker_client=client)
    reg.destroy("c0ntainer")
    assert client.last_lookup == "c0ntainer"
    assert client.container.removed is True


@pytest.mark.unit
def test_registry_destroy_is_idempotent_on_missing_container():
    class FakeDocker:
        def __init__(self) -> None:
            self.containers = self

        def get(self, container_id: str):
            raise RuntimeError("404 not found")

    reg = RegistryRunner({"http": FakeRunner()}, docker_client=FakeDocker())
    reg.destroy("gone")  # must not raise


# ---------- Store ----------


@pytest.mark.unit
def test_store_lifecycle_transitions():
    s = SandboxStore()
    s.add_queued("j1", "http")
    assert s.get("j1").status == "queued"

    s.mark_running("j1", "cabc123", "http://127.0.0.1:1234")
    r = s.get("j1")
    assert r.status == "running"
    assert r.container_id == "cabc123"
    assert r.url == "http://127.0.0.1:1234"
    assert r.started_at is not None

    s.mark_terminated("j1")
    r = s.get("j1")
    assert r.status == "terminated"
    assert r.terminated_at is not None


@pytest.mark.unit
def test_store_counts_and_ordering():
    s = SandboxStore()
    s.add_queued("a", "http")
    s.add_queued("b", "browser")
    s.mark_running("a", "c1", "http://x")
    s.mark_failed("b", "boom")
    counts = s.counts()
    assert counts["running"] == 1
    assert counts["failed"] == 1
    assert counts["queued"] == 0
    listing = s.list()
    # newest first
    assert listing[0].job_id == "b"
    assert listing[1].job_id == "a"


# ---------- Consumer ----------


@pytest.mark.unit
def test_consumer_updates_store_on_success(caplog):
    q, runner, store = JobQueue(), FakeRunner(), SandboxStore()
    c = Consumer(q, runner, store, poll_interval=0.05)
    caplog.set_level(logging.INFO, logger="orchestrator.consumer")
    c.start()
    try:
        job = Job.create("http")
        store.add_queued(job.job_id, job.type)
        fut = q.enqueue(job)
        sandbox = fut.result(timeout=2.0)
        record = store.get(job.job_id)
        assert record.status == "running"
        assert record.container_id == sandbox.container_id
        assert record.url == sandbox.url
    finally:
        c.stop()


@pytest.mark.unit
def test_consumer_marks_failed_on_runner_error():
    q, runner, store = JobQueue(), FakeRunner(fail=True), SandboxStore()
    c = Consumer(q, runner, store, poll_interval=0.05)
    c.start()
    try:
        job = Job.create("http")
        store.add_queued(job.job_id, job.type)
        fut = q.enqueue(job)
        with pytest.raises(RuntimeError, match="boom"):
            fut.result(timeout=2.0)
        record = store.get(job.job_id)
        assert record.status == "failed"
        assert "boom" in record.error
    finally:
        c.stop()


# ---------- API: /jobs ----------


@pytest.mark.unit
def test_post_jobs_json_returns_url_on_success():
    q, runner, store = JobQueue(), FakeRunner(), SandboxStore()
    reg = make_registry(runner)
    c = Consumer(q, reg, store, poll_interval=0.05)
    app = create_app(queue=q, consumer=c, runner=reg, store=store, provision_timeout=2.0)
    try:
        client = app.test_client()
        resp = client.post("/jobs", json={"type": "http"})
        assert resp.status_code == 201
        body = resp.get_json()
        assert body["url"].startswith("http://")
        assert body["containerId"]
    finally:
        c.stop()


@pytest.mark.unit
def test_post_jobs_form_redirects_to_dashboard():
    q, runner, store = JobQueue(), FakeRunner(), SandboxStore()
    reg = make_registry(runner)
    c = Consumer(q, reg, store, poll_interval=0.05)
    app = create_app(queue=q, consumer=c, runner=reg, store=store, provision_timeout=2.0)
    try:
        client = app.test_client()
        resp = client.post("/jobs", data={"type": "http"})
        assert resp.status_code == 303
        assert resp.headers["Location"].endswith("/")
        # store reflects the successful provisioning
        assert any(r.status == "running" for r in store.list())
    finally:
        c.stop()


@pytest.mark.unit
def test_post_jobs_rejects_unknown_type():
    q, runner, store = JobQueue(), FakeRunner(), SandboxStore()
    reg = make_registry(runner, types=("http", "browser"))
    c = Consumer(q, reg, store, poll_interval=0.05)
    app = create_app(queue=q, consumer=c, runner=reg, store=store, provision_timeout=2.0)
    try:
        client = app.test_client()
        resp = client.post("/jobs", json={"type": "mystery"})
        assert resp.status_code == 400
        assert resp.get_json()["supported"] == ["browser", "http"]
    finally:
        c.stop()


@pytest.mark.unit
def test_post_jobs_rejects_missing_type():
    q, runner, store = JobQueue(), FakeRunner(), SandboxStore()
    reg = make_registry(runner)
    c = Consumer(q, reg, store, poll_interval=0.05)
    app = create_app(queue=q, consumer=c, runner=reg, store=store, provision_timeout=2.0)
    try:
        client = app.test_client()
        resp = client.post("/jobs", json={})
        assert resp.status_code == 400
    finally:
        c.stop()


@pytest.mark.unit
def test_post_jobs_returns_500_when_runner_fails():
    q, runner, store = JobQueue(), FakeRunner(fail=True), SandboxStore()
    reg = make_registry(runner)
    c = Consumer(q, reg, store, poll_interval=0.05)
    app = create_app(queue=q, consumer=c, runner=reg, store=store, provision_timeout=2.0)
    try:
        client = app.test_client()
        resp = client.post("/jobs", json={"type": "http"})
        assert resp.status_code == 500
        assert "boom" in resp.get_json()["error"]
        # store records it as failed
        assert any(r.status == "failed" for r in store.list())
    finally:
        c.stop()


@pytest.mark.unit
def test_post_jobs_returns_504_when_provisioning_times_out():
    class BlockingRunner:
        def __init__(self) -> None:
            self.release = threading.Event()

        def start(self, job):
            self.release.wait(timeout=2.0)
            raise RuntimeError("should have been cancelled")

    blocker = BlockingRunner()
    reg = make_registry(blocker)
    q, store = JobQueue(), SandboxStore()
    c = Consumer(q, reg, store, poll_interval=0.05)
    app = create_app(queue=q, consumer=c, runner=reg, store=store, provision_timeout=0.2)
    try:
        client = app.test_client()
        resp = client.post("/jobs", json={"type": "http"})
        assert resp.status_code == 504
        assert "timed out" in resp.get_json()["error"]
    finally:
        blocker.release.set()
        c.stop()


# ---------- API: destroy + listing ----------


@pytest.mark.unit
def test_destroy_sandbox_via_api():
    class SpyDocker:
        def __init__(self) -> None:
            self.removed: list[str] = []
            self.containers = self

        def get(self, container_id: str):
            cid = container_id
            spy = self

            class _C:
                def remove(self, force: bool = False) -> None:
                    spy.removed.append(cid)

            return _C()

    client = SpyDocker()
    runner = FakeRunner()
    reg = RegistryRunner({"http": runner}, docker_client=client)
    q, store = JobQueue(), SandboxStore()
    c = Consumer(q, reg, store, poll_interval=0.05)
    app = create_app(queue=q, consumer=c, runner=reg, store=store, provision_timeout=2.0)
    try:
        http = app.test_client()
        created = http.post("/jobs", json={"type": "http"}).get_json()
        job_id = created["jobId"]
        container_id = created["containerId"]

        resp = http.post(f"/sandboxes/{job_id}/destroy")
        assert resp.status_code == 200
        body = resp.get_json()
        assert body["status"] == "terminated"
        assert container_id in client.removed
    finally:
        c.stop()


@pytest.mark.unit
def test_destroy_sandbox_unknown_job_returns_404():
    q, runner, store = JobQueue(), FakeRunner(), SandboxStore()
    reg = make_registry(runner)
    c = Consumer(q, reg, store, poll_interval=0.05)
    app = create_app(queue=q, consumer=c, runner=reg, store=store, provision_timeout=2.0)
    try:
        client = app.test_client()
        resp = client.post("/sandboxes/does-not-exist/destroy")
        assert resp.status_code == 404
    finally:
        c.stop()


@pytest.mark.unit
def test_get_sandboxes_returns_list_and_counts():
    q, runner, store = JobQueue(), FakeRunner(), SandboxStore()
    reg = make_registry(runner, types=("http", "browser"))
    c = Consumer(q, reg, store, poll_interval=0.05)
    app = create_app(queue=q, consumer=c, runner=reg, store=store, provision_timeout=2.0)
    try:
        client = app.test_client()
        client.post("/jobs", json={"type": "http"})
        client.post("/jobs", json={"type": "browser"})
        resp = client.get("/sandboxes")
        assert resp.status_code == 200
        body = resp.get_json()
        assert body["supportedTypes"] == ["browser", "http"]
        assert body["counts"]["running"] == 2
        assert len(body["sandboxes"]) == 2
    finally:
        c.stop()


# ---------- Dashboard HTML ----------


@pytest.mark.unit
def test_dashboard_renders_html_with_types_and_records():
    q, runner, store = JobQueue(), FakeRunner(), SandboxStore()
    reg = make_registry(runner, types=("http", "browser"))
    c = Consumer(q, reg, store, poll_interval=0.05)
    app = create_app(queue=q, consumer=c, runner=reg, store=store, provision_timeout=2.0)
    try:
        client = app.test_client()
        client.post("/jobs", json={"type": "http"})
        resp = client.get("/")
        assert resp.status_code == 200
        body = resp.get_data(as_text=True)
        assert "Sandbox Orchestrator" in body
        assert '<option value="http">' in body
        assert '<option value="browser">' in body
        assert "running" in body
        # Destroy form is shown for running sandbox
        assert "/destroy" in body
    finally:
        c.stop()


# ---------- TTL + Reaper ----------


class FakeLifecycle:
    def __init__(self, alive_ids: set[str] | None = None) -> None:
        self.destroyed: list[str] = []
        self._alive: set[str] = set(alive_ids or [])

    def destroy(self, container_id: str) -> None:
        self.destroyed.append(container_id)
        self._alive.discard(container_id)

    def is_running(self, container_id: str) -> bool:
        return container_id in self._alive

    def mark_dead(self, container_id: str) -> None:
        self._alive.discard(container_id)


@pytest.mark.unit
def test_store_mark_running_records_expires_at():
    s = SandboxStore()
    s.add_queued("j1", "http")
    expiry = datetime.now(timezone.utc) + timedelta(minutes=5)
    s.mark_running("j1", "c1", "http://x", expires_at=expiry)
    assert s.get("j1").expires_at == expiry


@pytest.mark.unit
def test_consumer_sets_ttl_expires_at():
    q, runner, store = JobQueue(), FakeRunner(), SandboxStore()
    c = Consumer(q, runner, store, ttl=timedelta(minutes=5), poll_interval=0.05)
    c.start()
    try:
        job = Job.create("http")
        store.add_queued(job.job_id, job.type)
        before = datetime.now(timezone.utc)
        fut = q.enqueue(job)
        fut.result(timeout=2.0)
        record = store.get(job.job_id)
        assert record.expires_at is not None
        delta = (record.expires_at - before).total_seconds()
        assert 290 <= delta <= 310  # ~5 minutes
    finally:
        c.stop()


@pytest.mark.unit
def test_reaper_destroys_expired_and_marks_terminated():
    s = SandboxStore()
    s.add_queued("expired", "http")
    s.add_queued("fresh", "http")
    past = datetime.now(timezone.utc) - timedelta(seconds=1)
    future = datetime.now(timezone.utc) + timedelta(minutes=5)
    s.mark_running("expired", "c_old", "http://x", expires_at=past)
    s.mark_running("fresh", "c_new", "http://y", expires_at=future)

    lifecycle = FakeLifecycle(alive_ids={"c_old", "c_new"})
    reaper = Reaper(s, lifecycle, poll_interval=60.0)
    reaper.tick()

    assert lifecycle.destroyed == ["c_old"]
    assert s.get("expired").status == "terminated"
    assert s.get("fresh").status == "running"


@pytest.mark.unit
def test_reaper_marks_failed_when_container_died():
    s = SandboxStore()
    s.add_queued("j", "http")
    s.mark_running(
        "j", "cdead", "http://x",
        expires_at=datetime.now(timezone.utc) + timedelta(minutes=5),
    )

    lifecycle = FakeLifecycle(alive_ids=set())  # container is dead
    reaper = Reaper(s, lifecycle, poll_interval=60.0)
    reaper.tick()

    assert s.get("j").status == "failed"
    assert "exited" in s.get("j").error
    assert lifecycle.destroyed == []  # don't try to destroy a dead one


@pytest.mark.unit
def test_reaper_ignores_non_running_records():
    s = SandboxStore()
    s.add_queued("q", "http")  # queued
    s.add_queued("t", "http")
    s.mark_terminated("t")
    lifecycle = FakeLifecycle(alive_ids=set())
    Reaper(s, lifecycle, poll_interval=60.0).tick()
    assert s.get("q").status == "queued"
    assert s.get("t").status == "terminated"
    assert lifecycle.destroyed == []


@pytest.mark.unit
def test_dashboard_shows_ttl_countdown():
    q, runner, store = JobQueue(), FakeRunner(), SandboxStore()
    reg = make_registry(runner)
    c = Consumer(q, reg, store, ttl=timedelta(minutes=5), poll_interval=0.05)
    app = create_app(
        queue=q, consumer=c, runner=reg, store=store,
        ttl=timedelta(minutes=5), reaper_interval=60.0, provision_timeout=2.0,
    )
    try:
        client = app.test_client()
        client.post("/jobs", json={"type": "http"})
        resp = client.get("/")
        body = resp.get_data(as_text=True)
        assert resp.status_code == 200
        assert "ttl left" in body
        # Should show "4m 59s" or "5m 0s" etc — match any minutes digit followed by 's'
        import re
        assert re.search(r"\b[0-4]m \d+s\b", body), body
    finally:
        c.stop()


@pytest.mark.unit
def test_get_sandboxes_exposes_expires_at():
    q, runner, store = JobQueue(), FakeRunner(), SandboxStore()
    reg = make_registry(runner)
    c = Consumer(q, reg, store, ttl=timedelta(minutes=5), poll_interval=0.05)
    app = create_app(
        queue=q, consumer=c, runner=reg, store=store,
        ttl=timedelta(minutes=5), reaper_interval=60.0, provision_timeout=2.0,
    )
    try:
        client = app.test_client()
        client.post("/jobs", json={"type": "http"})
        body = client.get("/sandboxes").get_json()
        assert body["sandboxes"][0]["expires_at"] is not None
    finally:
        c.stop()


# ---------- Misc ----------


@pytest.mark.unit
def test_future_timeout_error_is_concurrent_futures():
    assert FutureTimeoutError is not None
