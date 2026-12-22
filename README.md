# Task Dependency Service

A backend service for a project management tool. Tasks stream in from upstream
tools over Kafka; the service stores them and shows, for any task, the full
ordered chain of tasks it depends on (ticket **TDS-142**, see `TASK.md`).

The design, its trade-offs, and the reasoning behind the assumptions below are in
**[design/DESIGN.md](design/DESIGN.md)**, with a flow and a sequence diagram.

A slide summary of the assignment (assumptions, design, flows, key classes, tests, scaling and future work) is in
**[presentation/](presentation/)**, as [PowerPoint](presentation/TDS-142%20Assignment%20Summary.pptx) (with speaker notes)
and [PDF](presentation/TDS-142%20Assignment%20Summary.pdf).

## Domain

- A **task** has an `id`, a `title` and an optional `parent_task_id`, the one task it depends on.
- A task with no `parent_task_id` is a root task.
- Tasks are created and updated by publishing events to the Kafka topic `tasks.events`.

## How it works

```
upstream ──► Kafka tasks.events ──► consumer ──► MongoDB ◄── API ◄── user
                     │                 │                      │
                     └─► tasks.events.dlq (invalid events)    └─► Redis (cache, optional)
```

- **Ingestion** (`python -m app.consumer`): validates each event, then upserts it by `id`.
  The upsert is idempotent and guarded by `version`. Offsets are committed only after the write, and invalid events go to a dead-letter topic.
- **Reads**: `GET /tasks/{id}/dependencies` resolves the chain in one MongoDB `$graphLookup` query.
  Complete chains are cached in Redis and invalidated precisely when an ancestor changes.
- **Order and duplicates do not matter**: only the parent pointer is stored and the chain is built
  when it is read, so the result is correct whatever order events arrive in, and replays are no-ops.

## Assumptions

The ticket left these points open. They were raised with the interviewer, who confirmed them.
The reasoning is in [design/DESIGN.md §3](design/DESIGN.md#3-assumptions-confirmed-by-the-interviewer).

1. **A dependency that has not arrived yet.** The chain returns **200** with the part that is known,
   `status: "incomplete"` and `missing_task_id`. It is never cached, so it is correct as soon as the
   missing task arrives.
2. **Event versions.** Events may carry an optional integer `version`. When present, an older version
   never overwrites a newer one. Without it, the last event in partition order wins.
3. **Message keys.** Kafka messages are keyed by task id, so all events for one task stay in order on
   one partition. A message whose key differs is still processed, with a warning.
4. **Scale.** Up to about 10⁶ tasks and chains up to 10,000 deep (`CHAIN_MAX_DEPTH`). A deeper chain
   returns `status: "truncated"`.
5. **Task ids.** They need not be UUIDs: any string of 1 to 128 characters from `[A-Za-z0-9_-]`.
6. **Freshness.** Changes are reflected immediately. In rare races, or while Redis is unavailable, a
   cached chain can be up to 60 s stale (the cache TTL).

Smaller assumptions made during implementation:

- `parent_task_id: ""` means "no dependency" (a root task).
- Titles are at most 512 characters.
- If the same `version` arrives twice with different content, the later one wins.
- Deleting tasks is out of scope: a task deleted upstream stays here.

## Stack

- **Python 3.11+**, FastAPI and Pydantic v2
- **Kafka** for task events (aiokafka)
- **MongoDB** for persistence (Motor)
- **Redis** for caching. It is optional: the service keeps working without it.

## Getting started

```bash
docker compose up -d --build --wait     # Kafka, MongoDB, Redis, API and consumer
pip install -e ".[dev]"                 # for the producer script and the tests
```

The API is at http://localhost:8000, and Swagger UI at http://localhost:8000/docs.
To run the API on the host instead, use `uvicorn app.main:app --reload` (copy `.env.example` to `.env`).

## API

`GET /tasks/{task_id}` returns a single task. It is unchanged.

`GET /tasks/{task_id}/dependencies` returns the ordered chain: the immediate dependency first, the root last.

```json
{
  "task_id": "demo-3",
  "status": "complete",
  "dependencies": [
    { "id": "demo-2", "title": "Task 2", "parent_task_id": "demo-1" },
    { "id": "demo-1", "title": "Task 1", "parent_task_id": "demo-0" },
    { "id": "demo-0", "title": "Task 0", "parent_task_id": null }
  ],
  "missing_task_id": null
}
```

| `status` | Meaning |
|---|---|
| `complete` | The chain reaches a root. A root task returns `dependencies: []`. |
| `incomplete` | An ancestor has not arrived yet. `missing_task_id` names it, and the chain is correct as soon as it arrives. |
| `cycle_detected` | Bad data contains a loop. The chain stops before the first repeated task. |
| `truncated` | The chain is deeper than `CHAIN_MAX_DEPTH` (default 10,000). |

Other responses: **404** for an unknown task, **422** for an invalid id, and **503** with `Retry-After` when MongoDB is down and the chain is not cached.

## Producing test events

Each message is a JSON object, keyed by the task id:

```json
{ "id": "<string>", "title": "<string>", "parent_task_id": "<string or null>", "version": 3 }
```

`version` is optional. When present, an older version never overwrites a newer one.

```bash
python -m scripts.produce_events chain --depth 5          # a chain, root first
python -m scripts.produce_events out-of-order --depth 5   # the leaf first
python -m scripts.produce_events replay --depth 3         # every event twice
python -m scripts.produce_events stale                    # version 2, then version 1
python -m scripts.produce_events cycle                    # bad data: A -> B -> A
python -m scripts.produce_events invalid                  # goes to tasks.events.dlq
python -m scripts.produce_events random --count 1000      # shuffled trees, with duplicates
```

Each run prints the URLs to query. `make demo` runs the out-of-order and replay scenarios and shows the results.

## Tests

| Command | What runs |
|---|---|
| `make test` (`pytest --cov`) | Unit and integration tests. Integration tests use real MongoDB, Redis and Kafka in throwaway containers (testcontainers), so Docker must be running. **100% line and branch coverage is enforced.** |
| `make perf` (`pytest -m perf -s`) | A 10,000-deep chain among 100,000 tasks, with p95 latency budgets |
| `make e2e` (`pytest -m e2e`) | One test per acceptance criterion, against the running compose stack: out-of-order arrival, replays, stale versions, cycles and a Redis outage |
| `make lint` | ruff |

Also included: a Hypothesis property test that applies random task histories against real MongoDB, in any order, with duplicates and stale versions, and checks the stored state and every chain against a reference model.

## Configuration

All settings come from environment variables (or `.env`). See `app/config.py`. The main ones:

| Variable | Default |
|---|---|
| `MONGODB_URL` | `mongodb://localhost:27017` |
| `REDIS_URL` | `redis://localhost:6379` |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |
| `CHAIN_MAX_DEPTH` | `10000` |
| `CACHE_TTL_SECONDS` | `60` |
| `LOG_LEVEL` | `INFO` |

Logs are JSON lines on stdout. Each request carries an `X-Request-ID`, and the consumer logs every batch.

## Connection details

| Service | From the host | From containers |
|---|---|---|
| Kafka | `localhost:9092` | `kafka:29092` |
| MongoDB | `mongodb://localhost:27017` | `mongodb://mongo:27017` |
| Redis | `redis://localhost:6379` | `redis://redis:6379` |

Database: `taskdb`. Collection: `tasks`, with a unique index on `id`.
Topics: `tasks.events` (6 partitions) and `tasks.events.dlq`.

## Changes to the scaffold

These were needed to make the scaffold install and run. Details are in `design/DESIGN.md` §4.

- `docker-compose.yml`: `bitnami/kafka:3.7` can no longer be pulled, so it is replaced with the official `apache/kafka:3.7.2`.
  Kafka now has separate listeners for the host and for containers. Topics are created explicitly with 6 partitions.
  The API and consumer services were added, health checks were added, and the obsolete `version:` key was removed.
- `pyproject.toml`: the invalid `build-backend` is fixed, package discovery is limited to `app*`, the non-existent `redis[asyncio]` extra is removed, and the test tooling was added.
- `.env.example`: the ports now match the compose file and this README.
- `app/db.py`: clients are created at startup instead of at import time. `app/config.py` uses the pydantic-settings v2 config style.
- `GET /tasks/{task_id}` keeps its contract. It now reads through the repository, which is backed by the new unique index on `id`.

If your network intercepts TLS, you can pass a CA bundle to the image build as the optional build secret `pip_cert` (see `Dockerfile`).
