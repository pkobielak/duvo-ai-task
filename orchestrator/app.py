from __future__ import annotations

import logging
from concurrent.futures import TimeoutError as FutureTimeoutError
from dataclasses import asdict
from datetime import datetime, timedelta, timezone

from flask import Flask, jsonify, redirect, render_template, request

from .consumer import Consumer
from .jobs import Job, JobQueue
from .reaper import Reaper
from .registry import RegistryRunner, UnknownSandboxTypeError, default_registry
from .store import SandboxStore

DEFAULT_PROVISION_TIMEOUT = 30.0
DEFAULT_TTL = timedelta(minutes=5)
DEFAULT_REAPER_INTERVAL = 10.0


def create_app(
    queue: JobQueue | None = None,
    consumer: Consumer | None = None,
    runner: RegistryRunner | None = None,
    store: SandboxStore | None = None,
    reaper: Reaper | None = None,
    ttl: timedelta = DEFAULT_TTL,
    reaper_interval: float = DEFAULT_REAPER_INTERVAL,
    provision_timeout: float = DEFAULT_PROVISION_TIMEOUT,
) -> Flask:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    app = Flask(__name__)
    q = queue or JobQueue()
    s = store or SandboxStore()
    r = runner or default_registry()
    c = consumer or Consumer(q, r, s, ttl=ttl)
    rp = reaper or Reaper(s, r, poll_interval=reaper_interval)
    c.start()
    rp.start()

    def _wants_html() -> bool:
        return request.mimetype in (
            "application/x-www-form-urlencoded",
            "multipart/form-data",
        )

    def _serialise(record) -> dict:
        d = asdict(record)
        for k in ("created_at", "started_at", "terminated_at", "expires_at"):
            if d.get(k) is not None:
                d[k] = d[k].isoformat()
        return d

    @app.post("/jobs")
    def enqueue_job():
        html = _wants_html()
        if html:
            job_type = request.form.get("type")
        else:
            data = request.get_json(silent=True) or {}
            job_type = data.get("type")

        if not job_type:
            if html:
                return redirect("/", code=303)
            return jsonify(error="type is required"), 400
        if job_type not in r.supported_types():
            if html:
                return redirect("/", code=303)
            return jsonify(
                error=f"unknown type: {job_type}",
                supported=r.supported_types(),
            ), 400

        job = Job.create(type=job_type)
        s.add_queued(job.job_id, job.type)
        fut = q.enqueue(job)
        try:
            sandbox = fut.result(timeout=provision_timeout)
        except FutureTimeoutError:
            if html:
                return redirect("/", code=303)
            return jsonify(
                jobId=job.job_id,
                type=job.type,
                error="provisioning timed out",
            ), 504
        except UnknownSandboxTypeError as exc:
            return jsonify(error=str(exc)), 400
        except Exception as exc:
            if html:
                return redirect("/", code=303)
            return jsonify(
                jobId=job.job_id,
                type=job.type,
                error=str(exc),
            ), 500

        if html:
            return redirect("/", code=303)
        record = s.get(job.job_id)
        return jsonify(
            jobId=job.job_id,
            type=job.type,
            containerId=sandbox.container_id,
            url=sandbox.url,
            expiresAt=record.expires_at.isoformat() if record and record.expires_at else None,
        ), 201

    @app.post("/sandboxes/<job_id>/destroy")
    def destroy_sandbox(job_id: str):
        html = _wants_html()
        record = s.get(job_id)
        if record is None:
            if html:
                return redirect("/", code=303)
            return jsonify(error="not found"), 404

        if record.container_id:
            try:
                r.destroy(record.container_id)
            except Exception as exc:
                if html:
                    return redirect("/", code=303)
                return jsonify(error=str(exc)), 500

        updated = s.mark_terminated(job_id)
        if html:
            return redirect("/", code=303)
        return jsonify(_serialise(updated)), 200

    @app.get("/sandboxes")
    def list_sandboxes():
        return jsonify(
            queued=q.size(),
            supportedTypes=r.supported_types(),
            counts=s.counts(),
            sandboxes=[_serialise(rec) for rec in s.list()],
        ), 200

    @app.get("/health")
    def health():
        return jsonify(
            queued=q.size(),
            supportedTypes=r.supported_types(),
            counts=s.counts(),
            ttlSeconds=int(ttl.total_seconds()),
        ), 200

    @app.get("/")
    def dashboard():
        return render_template(
            "dashboard.html",
            records=s.list(),
            counts=s.counts(),
            queued=q.size(),
            supported_types=r.supported_types(),
            ttl_seconds=int(ttl.total_seconds()),
            now=datetime.now(timezone.utc),
        )

    app.extensions["queue"] = q
    app.extensions["consumer"] = c
    app.extensions["runner"] = r
    app.extensions["store"] = s
    app.extensions["reaper"] = rp
    return app
