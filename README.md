# Sandbox Orchestrator

A small Flask service that provisions isolated sandboxes (Docker containers) on demand. Built to the 5-step spec: queue → real containers → multiple types → observability → TTL/failure lifecycle.

## Requirements

- Python 3.12+
- `uv` (`brew install uv`)
- Docker (Desktop / Colima / OrbStack) — daemon reachable via the usual socket

## Run

```bash
uv run python main.py
# → http://127.0.0.1:5050
```

Open the dashboard at **http://127.0.0.1:5050/** — auto-refreshes every 3 s, lets you create and destroy sandboxes.

## Tests

```bash
uv run pytest -m unit          # 28 fast, no Docker
uv run pytest -m integration   # 2 real-Docker tests (nginx + chrome CDP)
uv run pytest                  # all 30
```

Integration tests skip automatically if the Docker daemon isn't reachable.

## API

| Method | Path | Description |
|---|---|---|
| `POST` | `/jobs` | Create sandbox. JSON body `{type: "http" \| "browser"}` → `201 {jobId, containerId, url, expiresAt}`. Form body → `303 → /`. |
| `POST` | `/sandboxes/<jobId>/destroy` | Force-remove the container, mark `terminated`. |
| `GET`  | `/sandboxes` | Full state: `{queued, supportedTypes, counts, sandboxes:[…]}`. |
| `GET`  | `/health`    | `{queued, supportedTypes, counts, ttlSeconds}`. |
| `GET`  | `/`          | HTML dashboard. |

### Supported sandbox types

| Type | Image | Exposed port | Usage |
|---|---|---|---|
| `http` | `nginx:alpine` | 80 | Plain HTTP server; hit `url` directly. |
| `browser` | `chromedp/headless-shell` | 9222 | Chrome DevTools Protocol. `GET {url}/json/version` → `webSocketDebuggerUrl`. |

Adding a new type is ~3 lines in `orchestrator/registry.py::default_registry` — append a `DockerSandboxRunner(DockerSpec(image=..., container_port=..., ...))`.

## Architecture

```
   POST /jobs                              consumer (thread)
   ─────────────▶ JobQueue ──(Job, Future)─▶ RegistryRunner.start(job)
                                              │
                                              ▼
                                         DockerSandboxRunner
                                              │ docker.containers.run
                                              ▼
                        SandboxStore ◀── container (nginx / chrome)
                                              ▲
   GET /, /sandboxes ─────────────── reads ───┤
                                              │
                          Reaper (thread, 10s tick)
                            ├─ expires_at reached → destroy + terminated
                            └─ container.status != running → failed
```

- **JobQueue** — `queue.Queue` of `(Job, Future[Sandbox])`. Single consumer serialises provisioning.
- **RegistryRunner** — `type → SandboxRunner` dispatcher; also owns the shared Docker client for `destroy` / `is_running`.
- **SandboxStore** — thread-safe, in-memory, immutable `SandboxRecord`s. Source of truth for observability.
- **Consumer** — pulls from queue, invokes runner, updates store, resolves future.
- **Reaper** — background thread enforcing 5-minute TTL and detecting unexpected container death.

## Defaults

| Knob | Default | Location |
|---|---|---|
| Port | `5050` | `main.py` |
| TTL | 5 minutes | `app.py::DEFAULT_TTL` |
| Reaper tick | 10 seconds | `app.py::DEFAULT_REAPER_INTERVAL` |
| Provisioning timeout | 30 seconds | `app.py::DEFAULT_PROVISION_TIMEOUT` |

Override with kwargs to `create_app(...)` — e.g. for demos:

```python
from datetime import timedelta
from orchestrator.app import create_app
app = create_app(ttl=timedelta(seconds=30), reaper_interval=2.0)
app.run(host="127.0.0.1", port=5050, use_reloader=False)
```

## Design tradeoffs

This is one of many possible sandbox-orchestration designs — the right fit depends on the overall system architecture (scale, tenancy, latency, ops budget). The choices here are deliberately the smallest coherent thing that fulfils the spec end-to-end.

- **Storage: in-memory** (`dict` + `queue.Queue`). Zero infra, honest for a single-node demo; the obvious cost is that a process restart wipes both the queue and the dashboard history. Swap for SQLite for in-process durability, Redis/Postgres if multiple orchestrator instances need shared state, or a proper broker (BullMQ, SQS, NATS, RabbitMQ) if jobs need retries, DLQs, or fair-share scheduling. These upgrades slot in behind the existing `JobQueue` and `SandboxStore` surfaces without touching the consumer or reaper.
- **Sandbox runtime: local Docker.** Easiest path to real isolation on a laptop. The solution space is broad and each point has a different operating profile — the "best" choice is a function of the surrounding system, not an absolute:
  - **Docker / containerd** (used here) — cheap, widely understood, single host, weak against hostile code.
  - **microVMs** (Firecracker / Kata / gVisor — Fly Machines, AWS Fargate-MicroVM, E2B) — hardware-grade isolation, sub-second cold start, more moving parts.
  - **Kubernetes pods** (optionally with gVisor/Kata) — horizontal scale, multi-tenant friendly, heavy ops.
  - **Wasm runtimes / unikernels** — extreme density and fast boot, narrow language/workload support.
- **Dispatch: single-threaded consumer.** Serialises container starts, easy to reason about, natural concurrency cap. Scale out by running N consumers against the same queue when provisioning throughput matters.
- **Failure detection: polled every 10 s.** A Docker event-stream subscriber would give sub-second latency; worth the complexity only when sandbox counts or failure rates justify it.

## Known gaps

- **No startup reconciliation**: orphaned `orchestrator.job_id`-labelled containers from a previous process aren't re-adopted.
- **504 doesn't cancel provisioning**: if `POST /jobs` times out, the consumer still finishes starting the container — it'll appear in the dashboard shortly and get reaped on TTL.

## Project layout

```
orchestrator/
  app.py            # Flask factory, routes, dual JSON/form handling
  jobs.py           # Job + JobQueue (Future-based)
  sandbox.py        # Sandbox dataclass + SandboxRunner Protocol
  docker_runner.py  # DockerSpec + DockerSandboxRunner (generic)
  registry.py       # RegistryRunner (type dispatcher) + default_registry()
  consumer.py       # Worker thread, resolves futures, updates store
  store.py          # SandboxStore + SandboxRecord (immutable via dataclasses.replace)
  reaper.py         # TTL + failure-detection thread
  templates/dashboard.html
tests/
  conftest.py       # FakeRunner, make_registry helpers
  test_unit.py      # 28 unit tests
  test_integration.py  # 2 real-Docker tests
main.py             # entrypoint
```
