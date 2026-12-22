# TDS-142 · Dependency Chain — Design

Status: **Implemented**; the assumptions in §3 were confirmed by the interviewer · Date: 2026-12-09

---

## 1. Summary

Tasks reach the service as JSON events on the Kafka topic `tasks.events`. They can arrive in any order and more than once.
This change adds two things:

1. A **consumer worker** that turns every event into an **idempotent upsert** in MongoDB.
2. A new endpoint, **`GET /tasks/{task_id}/dependencies`**, that returns the ordered chain of ancestors (immediate dependency first, root last).

The service stores only the pointer `parent_task_id` and **builds the chain when it is read**, using one MongoDB `$graphLookup` query.
Because nothing is derived when an event is written, the order in which events arrive cannot corrupt anything.
Redis caches complete chains and is invalidated precisely. It is an optimisation and a fallback, never a dependency: the service works without it.

## 2. Scope

| In scope (per ticket) | Out of scope (per ticket, not built) |
|---|---|
| Consuming `tasks.events` and persisting tasks | Editing or deleting tasks through this service |
| `GET /tasks/{id}/dependencies` (upward chain) | A task's dependents (downward view) |
| Safe handling of out-of-order, duplicate and replayed events | UI |
| A script that produces test events for an end-to-end demo | Tasks with more than one dependency |
| Handling a cycle in bad data without hanging | Authentication and authorisation (see §10, noted as a gap) |
| Structured logging | Metrics endpoint, tracing and health endpoints (not requested) |

The existing `GET /tasks/{task_id}` endpoint keeps the same contract. Only its wiring changes (clients are created at startup and an index is added).

## 3. Assumptions (confirmed by the interviewer)

These questions were sent to the interviewer, who confirmed the assumptions below and asked for them to be noted in the README. The README lists them in short form; this section keeps the reasoning.

| # | Question | Assumption |
|---|---|---|
| Q1 | **What should the chain show while an ancestor has not arrived yet?** (F → D, and D is not in our records) | Return **200** with the part of the chain we can resolve, `status: "incomplete"` and `missing_task_id: "D"`. The task exists, so 404 would be wrong. Hiding F until D arrives would break the first acceptance criterion. Incomplete results are **never cached**, so the chain is correct as soon as D lands. |
| Q2 | Do events carry a **version or `updated_at`**? The documented schema has neither. | An optional integer `version` is accepted. When it is present, an older event can never overwrite a newer one. When it is absent, the last write in partition order wins (see §6.3 for the limitation). |
| Q3 | Is the Kafka **message key the task id**? | Yes. Our producer sets it, which keeps all events for one task in order on one partition. |
| Q4 | Expected scale: tasks per project and **maximum chain depth**? | Up to about 10⁶ tasks and chains of up to about 10⁴ deep. The depth guard `CHAIN_MAX_DEPTH` defaults to 10,000; a longer chain returns `status: "truncated"`. |
| Q5 | Format of the id: are they always UUIDs? | Any non-empty string of up to 128 characters from `[A-Za-z0-9_-]`. Upstream tools may not use UUIDs. |
| Q6 | Is a short delay before an update shows in the chain acceptable? | Yes. Invalidation is immediate. A TTL (60 s) only limits staleness in rare race or outage cases (§7.3). |

## 4. Review of the scaffold provided (findings)

These are fixed as part of this work, with the smallest change that unblocks each one. The README lists them under "Changes to the scaffold".

| Finding | Impact | Fix |
|---|---|---|
| `docker-compose.yml` uses `bitnami/kafka:3.7`, **which can no longer be pulled** (Bitnami withdrew its public catalog in 2025; verified) | The stack does not start | Use the official `apache/kafka:3.7.2` image (KRaft mode) |
| Kafka advertises only `localhost:9092` | Containers (API and worker) cannot reach the broker | Two listeners: `INTERNAL://kafka:29092` and `EXTERNAL://localhost:9092` |
| Topics are auto-created with **1 partition** | The consumer cannot scale horizontally | An init step creates `tasks.events` (6 partitions) and `tasks.events.dlq` |
| The ports in `.env.example` (27018, 16379, 19094) **do not match** the compose file and README (27017, 6379, 9092) | Copying the file to `.env` breaks every connection | Align `.env.example` with the compose file and README |
| `pyproject.toml`: `build-backend = "setuptools.backends.legacy:build"` is not a valid backend | `pip install -e .` fails | `setuptools.build_meta` |
| With the backend fixed, setuptools still refuses the flat layout (`app/`, `design/`, `tests/` are all "top-level packages") | `pip install -e .` still fails | `[tool.setuptools.packages.find] include = ["app*"]` |
| `redis[asyncio]` is not a real extra (asyncio support is built into redis-py) | A warning on every install | `redis>=5.0.0` |
| No index on `tasks.id` | Every lookup scans the whole collection. Nothing stops duplicate ids. | **Unique index on `id`**, created at startup (idempotent) |
| `Task.id` has a `default_factory=uuid4` | An event with no `id` would silently create a phantom task | A separate `TaskEvent` ingestion model in which `id` is **required** and strictly typed |
| `motor` is deprecated in favour of the async API in PyMongo | Long-term maintenance risk only. It works today. | **Kept.** Migrating to `pymongo.AsyncMongoClient` is a mechanical follow-up and is not needed for this story. |
| Clients are created when `db.py` is imported, and settings use the v1-style `class Config` | Hard to test (no dependency injection), and deprecation warnings | Create clients in the FastAPI `lifespan`, inject them with `Depends`, use `SettingsConfigDict` |
| `version:` key in compose | Obsolete, causes a warning | Remove it |

## 5. Technology choices

| Concern | Choice | Why / alternatives considered |
|---|---|---|
| Event stream | **Kafka** (kept) | It is the integration contract with upstream. It gives ordering per key, consumer groups for horizontal scale, and replay. Nothing else is needed. |
| Kafka client | **aiokafka** (kept) | Asyncio-native and fits FastAPI. `confluent-kafka` (librdkafka) has higher throughput but its asyncio support is newer. Worth switching only if throughput becomes the bottleneck. |
| Store | **MongoDB** (kept) | `$graphLookup` walks the parent pointers **inside the server in one round trip**, with cycle-safe deduplication and a `maxDepth` limit. PostgreSQL `WITH RECURSIVE` would be equally good, but changing the store gives nothing here. A graph database (Neo4j) is excessive for a tree where each task has one parent. |
| Cache | **Redis** (kept) | Serves hot chains in about 1 ms and lets reads succeed when MongoDB is down (§8). It is optional on every path. |
| API | FastAPI + Pydantic v2 (kept) | Already in place. |
| Tests | pytest, pytest-asyncio, **testcontainers**, **Hypothesis**, fakeredis, pytest-cov | See §11. `mongomock` does **not** support `$graphLookup`, so the repository has to be tested against real MongoDB. |

**Verdict:** the stack suits this problem and is kept as given. The only change is replacing the Kafka image, which can no longer be pulled.

## 6. Ingestion (write path)

### 6.1 Event contract

```json
{ "id": "F", "title": "Deploy", "parent_task_id": "D", "version": 3 }
```

- `TaskEvent` uses strict types: `id` and `title` are required strings with length limits, `parent_task_id` is optional, and `version` is an optional integer from 0 to 2⁶³−1 (the largest integer MongoDB stores; a larger one would fail at write time).
  Typed string ids with a restricted character set also block **operator injection** into MongoDB, such as `"id": {"$ne": null}`.
- `parent_task_id: ""` is read as "no dependency" (a root), because some tools send an empty string for "none". Rejecting it would lose the whole task.
- A **self-reference** (`parent_task_id == id`) is stored as written and reported as `cycle_detected` when the chain is read. Bad data is never silently rewritten.

**Why a separate `TaskEvent` model instead of reusing `Task`.** The two models sit on opposite sides of the service. `TaskEvent` is what we *accept* from upstream: untrusted input. `Task` is what we *return*: the existing `GET /tasks/{task_id}` response, and the items of the chain. Each needs different rules:

| Concern | `Task` (output, from the scaffold) | `TaskEvent` (input) |
|---|---|---|
| Missing `id` | Filled with a new UUID (`default_factory=uuid4`), which would silently create a phantom task | Required: the event is rejected and goes to the DLQ |
| Types | Lax coercion | `strict=True`: `"3"`, `3.0` or `true` as a `version` is rejected rather than silently read as the integer 3 |
| Ids and title | Any string | Ids: 1–128 characters of `[A-Za-z0-9_-]`, so only plain strings reach MongoDB filters (no objects such as `{"$ne": null}`, no operator characters); title: at most 512 characters |
| `parent_task_id: ""` | Kept as `""`, a parent that can never exist | Normalised to `None` (a root) |
| `version` | Not part of the public contract | Optional ordering field, 0 to 2⁶³−1 (§6.3) |
| Mutability | Mutable | `frozen=True`: an event cannot be changed after validation |

Using one model for both would either weaken validation of the input or change the public API's contract, and the ticket says the existing endpoint stays as it is. The cost is two small classes, so keeping them separate is the cheaper option.

### 6.2 Consumer worker

- **Where the consumer runs (decision).** HTTP requests are served only by the API in both options. The question is where the Kafka polling loop runs.

  | | **A. Background task inside the API** (rejected) | **B. Separate worker process** (chosen) |
  |---|---|---|
  | What it is | An `asyncio` task started in the FastAPI `lifespan`, sharing the API's process and event loop | `python -m app.consumer`: same codebase and Docker image, different start command |
  | Scaling | Tied to the API. Every API replica joins the consumer group, so replicas beyond the partition count (6) sit idle as consumers. | API replicas follow read traffic. Consumer replicas follow event volume, up to the partition count. |
  | Deploys | Every API deploy or restart triggers a consumer-group rebalance, which pauses ingestion on all partitions | API deploys do not affect ingestion, and the reverse holds |
  | Failure isolation | A slow bulk write, a backoff loop during a MongoDB outage, or a crash in the consumer shares the event loop with HTTP requests and can add latency or take the API down | A consumer failure cannot affect read latency or availability |
  | Lifecycle | API startup, shutdown and offset commits are coupled, so graceful shutdown must handle both | Each process has its own simple startup, SIGTERM handling and commit logic |
  | Cost | One process; slightly simpler for local runs | One more small container in compose |

  **Why A was rejected:** the ticket requires reliable ingestion and responsive reads as projects grow. Coupling the two in one process makes each a risk to the other, and it ties consumer scaling to API scaling. The only cost of B is one more container running the same image, so the trade is clearly in B's favour.
- It runs in the consumer group `task-service`. **Auto-commit is off**, and offsets are committed **only after** the batch is stored in MongoDB. This gives **at-least-once** delivery, and the idempotent upserts make it effectively-once.
- Processing a batch:
  1. Parse and validate each record. Invalid records go to `tasks.events.dlq`, with headers that carry the error and the original topic, partition and offset. Then they are skipped, so one poison message never blocks a partition.
     A record whose Kafka key differs from its task id is still processed, with a warning: per-task ordering depends on upstream keying by task id.
  2. **Group by task id.** Events for the same task are applied **in arrival order**; different tasks are applied **concurrently** (bounded to 32 writes in flight). The result is identical to applying the events one by one.
  3. Each event is one `update_one(..., upsert=True)` (§6.3). Per-event results are needed to tell `applied`, `duplicate` and `stale` apart, and to invalidate only tasks that changed; `bulk_write` reports only totals.

  *Considered and rejected:* collapsing the events for one task within a batch to the "winner" before writing. With a mix of versioned and unversioned events it can produce a different result from sequential processing. Saving a few writes for in-batch duplicates is not worth that.
  4. An event MongoDB refuses for a reason retrying cannot fix (a write error such as a collection validation rule, or a value it cannot encode) is returned as `rejected` and sent to the DLQ with the reason `rejected by the task store`. Without this, the worker would crash, restart, read the same event and crash again: the partition would be stuck for good.
  5. Invalidate the cache for the tasks that changed (§7.3). This is best effort.
  6. Commit offsets.
- **Transient errors** from MongoDB (network, failover, timeouts) are retried with exponential backoff and jitter, and the offset is not committed. The partition pauses instead of losing data or reordering it. Any other error (for example, MongoDB rejecting our credentials) stops the worker, which the container restarts; nothing is committed, so nothing is lost.
- **Graceful shutdown** on SIGTERM: stop fetching, finish the batch in progress, commit, close.

### 6.3 Idempotency: duplicates, replays and stale events

The idempotency key is the **natural key `id`**, enforced by a unique index. No separate store of processed event ids is needed, because applying the same event again yields the same document.

**What `version` means.** `version` is an optional integer that upstream increases each time a task changes. It answers one question: *is this event newer than what is already stored?*
Idempotency alone does not answer it. Replaying an event is harmless only while nothing newer has been stored. Kafka keeps the events of one task in order *within its partition*, which covers producer retries and offset replays. It does not cover an upstream system re-sending an old payload as a new message, or the brief reordering after partitions are added. With `version`, an old event can never overwrite newer data, whatever the delivery path.

The check and the write are a **single atomic operation**: the version is part of the upsert's filter, so there is no read-then-write race between consumers.

- **The stored version is not newer:** the filter matches and the task is updated.
- **A newer version is stored:** the filter misses, so the upsert tries to *insert* a second document with the same `id`. The unique index refuses it with `DuplicateKeyError`.
- **The one retry:** a first `DuplicateKeyError` can also mean another consumer inserted the same new task at the same moment. So the write is retried once: in that race the retry now matches, while a newer stored version makes it fail again. The event is then **stale** and is skipped.

`version` is optional because the documented schema did not have it (Q2). The rules for events without one are in the table below.

| Situation | Mechanism | Result |
|---|---|---|
| The same event delivered twice (retry, rebalance, offset replay) | Upsert by `id` with `$set` of the same values | MongoDB reports `matched=1, modified=0`. The event is counted as a **duplicate**, and nothing is invalidated. |
| Two consumers race to insert the same new id | Unique index | One insert wins. The other gets `DuplicateKeyError` and retries once, which now matches the stored task: `applied` or `duplicate`. |
| An **older** event arrives after a newer one (when `version` is present) | Filter `{id, $or: [{version: {$lte: v}}, {version: null}]}` with `upsert=True` | The filter does not match, the upsert tries to insert, and the unique index raises `DuplicateKeyError` (also on the retry). The event is counted as **stale** and ignored. |
| The same `version` arrives again with different content | `$lte` matches equal versions | The later one wins (upstream reused a version number; we cannot know which is right). |
| An unversioned event arrives for a task stored with a version | No guard without a version | Applied; the stored `version` is kept, so later older versioned events are still rejected. |
| An older event arrives after a newer one (no `version`) | Per-key ordering from Kafka | Correct for retries by the Kafka producer (idempotent producer) and for offset replays, which apply events in their original order. It **cannot** be detected if an upstream system re-sends an old payload as a new message. That is why we ask Q2. |

A separate idempotency-key store, such as Redis `SETNX event_id`, was **rejected**. Events have no `event_id`, the upsert is already idempotent, and such a store adds a second system that can fail or drift.

## 7. The dependency chain (read path)

### 7.1 API contract

`GET /tasks/{task_id}/dependencies`

```json
{
  "task_id": "F",
  "status": "complete",
  "dependencies": [
    { "id": "E", "title": "Build",  "parent_task_id": "D" },
    { "id": "D", "title": "Design", "parent_task_id": null }
  ],
  "missing_task_id": null
}
```

| Case | HTTP | `status` |
|---|---|---|
| Every ancestor is present and the last one is a root | 200 | `complete` (a root task returns `dependencies: []`) |
| An ancestor has not arrived yet | 200 | `incomplete`, with `missing_task_id` |
| Bad data contains a loop | 200 | `cycle_detected` (the chain stops before the first repeated task) |
| The chain is deeper than `CHAIN_MAX_DEPTH` | 200 | `truncated` |
| The task is unknown | 404 | — (`{"detail": "Task not found"}`, the same shape as the existing endpoint) |
| The task id is invalid | 422 | — |
| MongoDB is unreachable or too slow (query over 5 s), and the cache has no entry | 503 + `Retry-After` | — |
| Any other MongoDB error (a real fault, not an outage) | 500, logged with its traceback | — |

### 7.2 Algorithm

1. Fetch the task: `find_one({id: T})`. Not found: 404.
2. Fetch its ancestors in **chunks of 1,000** with `$graphLookup`, which follows `parent_task_id` → `id` inside the server, using the unique index at every hop:

   ```js
   [{ $match: { id: <first unfetched ancestor> } },
    { $graphLookup: { from: "tasks", startWith: "$id",
        connectFromField: "parent_task_id", connectToField: "id",
        as: "chain", depthField: "depth", maxDepth: 999 } },
    { $project: { _id: 0, "chain.id": 1, "chain.title": 1,
                  "chain.parent_task_id": 1, "chain.depth": 1 } }]
   ```

   The next chunk starts at the parent of the deepest task in this one. Fetching stops at a root, at a task that has not arrived (an empty chunk), at a task already fetched (a cycle), or after `CHAIN_MAX_DEPTH` ancestors.
   Each query has a 5 s server-side limit (`maxTimeMS`).
3. `build_chain` (a pure function) walks the parent pointers from T through the fetched tasks and classifies the result. It does not trust result order:
   - it reaches a null parent: **complete** (a root task has an empty chain);
   - it reaches T itself or a task already in the chain: **cycle_detected**, and the chain stops before the repeat;
   - it has collected `CHAIN_MAX_DEPTH` tasks and the chain goes on: **truncated**;
   - it reaches a task that was not fetched: **incomplete**, with `missing_task_id`.

**Why chunks, not one query.** One `$graphLookup` returns every ancestor inside a single result document, and MongoDB documents are limited to 16 MB. A 9,000-deep chain with 512-character titles (up to 4 bytes per character) reached 19 MB and failed permanently, which we verified against MongoDB 7.
Chunks of 1,000 keep each result under about 2.5 MB, and well within `$graphLookup`'s 100 MB memory limit. The cost is one round trip per 1,000 ancestors; a 10,000-deep chain takes 11 queries, and it was measured faster than the single query (p95 0.62 s versus 0.75 s).

Alternatives considered:

| Option | Reads | Writes | Why not |
|---|---|---|---|
| A. One query per hop, from the application | O(depth) round trips | O(1) | 10,000 round trips for a deep chain |
| **B. `$graphLookup` in chunks (chosen)** | 1 round trip per 1,000 ancestors, O(depth) index seeks | O(1) | — |
| B′. A single `$graphLookup` for the whole chain | 1 round trip | O(1) | Fails on deep chains with long titles (16 MB document limit) |
| C. Store an `ancestors[]` path on every task | O(1) | O(size of subtree) for every late arrival or re-parenting. This is complex, and order-dependent writes are exactly what the ticket warns about. | Too much write amplification and the risk of corrupt state |
| D. Walk the chain in Redis with a Lua script | 1 round trip | Doubles the source of truth | Two stores to keep consistent |

**Why `$graphLookup` at read time and not materialised ancestors (option C).** Materialising means storing on every task its full path to the root, for example `F.ancestors = [E, D]`. A read is then one lookup. The reason it was rejected is the write side:

1. **The ordering problem moves to the write path, which is exactly what the ticket warns about.** To compute `F.ancestors` the consumer needs `E.ancestors`. If F arrives before E (out of order), F's path cannot be computed. When E finally arrives, every task already waiting below E has to be found and rewritten. Correctness then depends on how arrivals and repairs interleave across concurrent consumers. With read-time resolution, each event writes exactly one document, `{id, title, parent_task_id}`, and the result is the same in any order.
2. **Write amplification.** Re-parenting a task, or the late arrival of an ancestor, rewrites the ancestors of its whole subtree. With deep chains (Q4: up to 10⁴) one event can touch thousands of documents. Doing that atomically needs multi-document transactions or a repair process, plus a way to recover when it stops halfway.
3. **Replays stop being trivially safe.** Today a replayed event is a no-op upsert. With materialisation, a replayed or stale event can start a subtree rewrite, and every such rewrite needs the version rules as well.
4. **The read advantage is smaller than it looks.** The response contains each ancestor's title, so even with `ancestors[]` a read still has to fetch `depth` documents, unless titles are copied into every descendant, which makes renaming a task a subtree rewrite too. `$graphLookup` fetches the same documents with one index seek per hop, inside the server, and the cache serves repeated reads (p95 15 ms).
5. **One source of truth.** Only `parent_task_id` is stored, so state cannot drift. Bad data (a cycle, a missing parent) shows up as a status when the chain is read (`cycle_detected`, `incomplete`), instead of being frozen into stored paths.

The read-time cost is O(depth) index seeks, measured at p95 0.6 s for a 10,000-deep chain without the cache. The Redis cache (§7.3) is in effect a *disposable* materialisation: it is rebuilt from MongoDB on a miss and bounded by its TTL, so the trouble described above cannot corrupt the stored data. If reads ever came to dominate, the cache would be extended before adding stored paths.

Known limit: the response itself grows with the chain (about 0.6 MB for 10,000 ancestors with short titles). If chains far deeper than that turn up (Q4), the next step is to paginate the endpoint.

### 7.3 Cache and invalidation (Redis)

- `chain:{T}` holds the serialized **complete** chain of T, with a TTL of 60 s. Incomplete, cycle and truncated results are not cached.
- `members:{A}` is the set of tasks whose cached chain contains A. It is filled when a chain is cached and gets the same TTL.
- When the consumer writes a task X that **actually changed** (`modified=1` or a new insert), it deletes `chain:{X}` and every `chain:{m}` for `m` in `members:{X}`, in one pipeline. Keys are removed with `UNLINK` (memory is freed in the background) in commands of at most 1,000 keys, so invalidating a root with very many cached dependents cannot block Redis.
- Storing a chain (`SET chain:{T}` plus `SADD members:{A}` for each ancestor) runs as one `MULTI/EXEC` transaction, so an invalidation can never fall between the two and miss the new entry.
  This covers both re-parenting and a title change on an ancestor. A late arrival needs no invalidation, because incomplete chains were never cached.
- **The TTL is a safety net.** It limits staleness from the usual cache-aside race (a read computes an old chain while a write invalidates) and from invalidations missed while Redis was unavailable.
- Redis calls have a 50 ms socket timeout and sit behind a small **circuit breaker**. After repeated failures the cache is skipped for 30 s, so a Redis outage does not add latency to every request.

## 8. Failure modes and graceful degradation

| Component down | API `GET /tasks/{id}/dependencies` | Consumer |
|---|---|---|
| **Redis** | Reads go straight to MongoDB (slower, still correct). A warning is logged when the circuit opens and when it closes. | Stores data normally and skips invalidation (the TTL limits staleness) |
| **MongoDB** | Serves cache hits. A miss returns **503 + Retry-After** and logs an error. | Pauses: retries with backoff and commits nothing, so no data is lost |
| **MongoDB slow** | Each query is cut off after 5 s (`maxTimeMS`) and every socket after 10 s, then 503. No request hangs. | Treated as transient: retried |
| **Kafka** | Not affected (reads only) | Reconnects with backoff. Lag builds up and drains afterwards. If Kafka is unreachable at startup, the worker exits and its container restarts it. |
| Poison message (invalid, or refused by MongoDB) | — | Sent to the DLQ, counted and logged. The partition keeps moving. |
| Existing duplicate ids in old data | The unique index cannot be built; the API starts anyway and logs a warning | The worker stops with the error: the data must be cleaned before ingestion can resume safely |
| Cycle in the data | Returns `cycle_detected` and logs a warning. Never hangs. | Stored as is |

### 8.1 Edge cases

| Case | Behaviour | Proven by |
|---|---|---|
| A task arrives before its dependency | Stored at once; chain is `incomplete` with `missing_task_id`, then `complete` when the dependency arrives (nothing stale was cached) | `test_chain_is_incomplete_until_the_missing_task_arrives`, e2e `test_chain_is_correct_whatever_the_arrival_order` |
| Any arrival order, with duplicates and stale versions, in any batch split | Same final state and chains as applying the latest version of each task | Hypothesis: `test_any_arrival_order_with_replays_converges_to_the_latest_state` |
| The same event twice, or a whole replay | `duplicate`; no write, no invalidation, one document per id | `test_insert_then_duplicate_then_change`, e2e replay test |
| Two consumers insert the same new task at once | One document; the loser retries once | `test_concurrent_writers_of_the_same_new_task_create_one_document`, `test_insert_race_is_resolved_by_retrying_once` |
| An older version after a newer one | `stale`, ignored | `test_older_version_never_overwrites_a_newer_one`, e2e stale test |
| A task that depends on itself, or a loop of any length | `cycle_detected`, returned at once, never hangs | `test_cycles_terminate_and_are_reported`, property test of `build_chain` |
| A chain deeper than `CHAIN_MAX_DEPTH` | `truncated`, with the first `CHAIN_MAX_DEPTH` tasks | `test_chain_longer_than_max_depth_is_truncated`, `test_chunk_size_never_changes_the_chain` |
| A deep chain with long titles (beyond 16 MB in one document) | Fetched in chunks; `complete` | `test_deep_chain_with_long_titles_stays_under_the_16mb_document_limit` |
| A root task | `complete`, `dependencies: []` | unit, integration and e2e root tests |
| Unknown task / malformed id in the URL | 404 / 422 | `test_unknown_task_is_404`, `test_invalid_task_id_is_422` |
| Payload is not JSON, not an object, not UTF-8, has a lone surrogate, a missing or ill-formed field, or a Mongo operator | Dead-letter topic, with the reason and origin; the partition keeps moving | `test_invalid_events_are_rejected`, `test_undecodable_payloads_are_rejected`, e2e `test_invalid_events_never_block_valid_ones` |
| Kafka tombstone (null value) | Dead-letter topic | `test_invalid_records_go_to_the_dead_letter_sink` |
| `version` beyond 64 bits | Rejected at validation (it used to crash the worker in a loop) | `test_invalid_events_are_rejected` |
| An event MongoDB refuses (e.g. a validation rule) | `rejected`, dead-letter topic, worker keeps running | `test_event_refused_by_a_collection_validator_is_rejected`, `test_an_event_the_store_refuses_does_not_block_the_partition` |
| `parent_task_id: ""` | Treated as a root | `test_empty_parent_means_a_root_task` |
| Kafka key differs from the task id | Processed, with a warning | `test_message_key_that_differs_from_the_task_id_is_logged_and_processed` |
| A re-parented task or a renamed ancestor | Every cached chain containing it is invalidated | `test_invalidate_removes_own_chain_and_every_chain_containing_the_task`, `test_changed_ancestor_invalidates_cached_chains` |
| Thousands of cached chains depend on one changed task | All removed, in bounded `UNLINK` commands | `test_invalidating_a_task_with_many_cached_dependents_removes_them_all` |
| An unreadable cache entry (e.g. after a schema change) | Treated as a miss | `test_unreadable_entry_is_a_miss` |
| Redis down or slow | Bypassed after 50 ms; circuit opens; reads stay correct | `test_redis_down_still_serves_chains_from_mongo`, e2e Redis outage test |
| MongoDB down or slow | Cache hit 200; miss 503 with `Retry-After`; real faults 500 | `test_mongo_down_serves_cached_chains_and_503_otherwise`, route tests |
| Shutdown while waiting to retry | Exits cleanly, commits nothing | `test_run_worker_stops_cleanly_when_shut_down_while_the_store_is_down` |
| Offset commit fails after a rebalance | Logged; the records are redelivered and re-applied idempotently | `test_failed_commit_after_rebalance_is_logged_not_raised` |
| Invalid configuration (e.g. `CHAIN_MAX_DEPTH=0`) | Refused at startup | `test_settings_reject_non_positive_values` |

### 8.2 Known limitations (accepted)

- **Cache-aside race.** A read that computed a chain just before a write can store it just after the invalidation. The TTL (60 s) bounds this. Closing it fully would need versioned cache entries, which is not worth the complexity here.
- **Many concurrent misses for the same task** each compute the chain (no request coalescing). The cache absorbs repeated reads; coalescing is a later step if one hot, deep task appears.
- **Stale events without a `version`** cannot be detected when upstream re-sends an old payload as a new message (§6.3, Q2).
- **Mixed versioned and unversioned events for one task** follow the rules in §6.3, but the result depends on upstream being consistent.
- **The existing `GET /tasks/{id}`** keeps its original behaviour, including a 500 when MongoDB is down; changing it was out of scope.
- **Deletes** are out of scope: a deleted upstream task stays here, and chains through it remain `complete`.

## 9. Data model and indexes

Collection `taskdb.tasks`:

```
{ id: str (unique), title: str, parent_task_id: str | null, version: int | null }
```

- Unique index `{id: 1}`: idempotency, point lookups and every hop of `$graphLookup`.
- No index on `parent_task_id`. It would only serve the dependents view, which is out of scope.

## 10. Quality attributes

| Attribute | How it is addressed |
|---|---|
| **Scalability** | The API is stateless and scales horizontally. Consumers scale up to the partition count (6, can be raised). Chain reads take one round trip. Writes for different tasks in a batch run concurrently. MongoDB can shard on a hashed `id` (`$graphLookup` supports sharded `from` collections from 5.1 onwards). |
| **Observability** | **Structured logging only**: JSON lines from stdlib `logging`, one line per event, on stdout. See §10.1. Metrics, tracing and health endpoints were not requested and are not built. |
| **Reliability** | At-least-once consumption with commits after storage, idempotent writes, the version guard, the DLQ, and pausing instead of dropping data. |
| **Resilience** | Timeouts on every external call, retries with backoff and jitter, the Redis circuit breaker, the degradation matrix in §8, and the depth guard against pathological data. |
| **Testability** | Clients are injected through `lifespan` and `Depends`. Logic is layered (pure chain classification → repository → service → route) so each layer can be tested on its own. Integration tests run against real containers. |
| **Security** | Strict input validation (types, lengths, id charset) blocks NoSQL operator injection. Output size is bounded. Containers run as non-root. Secrets come only from the environment, and `.env` is in `.gitignore`. **Gaps noted, not built (out of scope):** authentication and authorisation on the API, Kafka SASL/TLS, Mongo and Redis authentication, rate limiting. |
| **Deployability** | One Docker image with two entrypoints (`api` and `consumer`). Compose brings up the whole stack with health checks on the infrastructure containers and `depends_on`, and creates the topics at startup. Configuration comes from the environment (twelve-factor). Indexes are created idempotently at startup. A Makefile wraps `up`, `demo`, `test`, `perf`, `e2e` and `lint`. |

### 10.1 Logging

| Where | Event | Level | Fields |
|---|---|---|---|
| Consumer | Batch processed | INFO | `partition`, `first_offset`, `last_offset`, `applied`, `duplicate`, `stale`, `invalid`, `rejected`, `duration_ms` |
| Consumer | Event processed | DEBUG | `task_id`, `partition`, `offset`, `result` |
| Consumer | Invalid event sent to the DLQ | WARNING | `partition`, `offset`, `error` (the payload is not logged) |
| Consumer | Event rejected by the task store | WARNING | `task_id`, `error` |
| Consumer | Message key does not match task id | WARNING | `task_id`, `partition`, `offset` |
| Consumer | Transient MongoDB error, retrying | WARNING | `attempt`, `backoff_s`, `error` |
| Consumer | Start, partitions assigned or revoked, shutdown | INFO | `group`, `partitions` |
| API | Request handled | INFO | `request_id`, `method`, `path`, `status`, `duration_ms` |
| API | Chain resolved | INFO | `request_id`, `task_id`, `status`, `length`, `cache` (`hit`, `miss` or `bypass`) |
| API | Cycle detected | WARNING | `task_id`, `length` |
| API | Redis circuit opened or closed | WARNING / INFO | `error` |
| API | MongoDB unavailable (503) | ERROR | `request_id`, `task_id`, `error` |
| API | Unhandled error (500) | ERROR | `request_id`, `method`, `path`, traceback |

- `request_id` is taken from an incoming `X-Request-ID` header or generated, and is returned in the response.
- Task titles are never logged, because they are customer content.
- The level is set by `LOG_LEVEL` (default `INFO`).

## 11. Testing strategy (target: 100 % line and branch coverage)

| Level | Tooling | What it proves |
|---|---|---|
| **Unit** | pytest, fakeredis, fakes | Chain classification (complete, incomplete, cycle, truncated, root), event validation and rejection, batch processing and retries, cache and circuit-breaker behaviour, route status codes |
| **Property-based** | Hypothesis | For random forests, plus random **permutations** of the events, **injected duplicates** and stale versions, the stored state and every chain equal a simple in-memory reference model. This covers the "any arrival order" and "replay is safe" criteria across the whole input space, not only the examples we pick. |
| **Integration** | testcontainers (MongoDB, Redis, Kafka) | The real `$graphLookup`, the unique index, the version-guarded upsert, invalidation in real Redis, consumer commit, retry and DLQ against a real broker |
| **End to end (acceptance)** | Docker Compose, the producer script, httpx | One test for each acceptance criterion, run against the running stack: produce F before D, poll the API, check `incomplete` then `complete`, replay D and check that nothing changed |
| **Resilience** | Unreachable addresses in integration tests; stopping the Redis container in e2e | Redis down: still 200 (and the circuit opens). MongoDB down: a cache hit gives 200, a miss gives 503. The consumer retries transient errors and shuts down cleanly mid-retry. An event MongoDB refuses does not stop the worker. |
| **Performance smoke** | pytest marker `perf`, run without coverage tracing | A 10,000-deep chain among 10⁵ tasks. Measured on a laptop: **p95 ≈ 0.6 s uncached, ≈ 15 ms cached**. The budget is 2 s uncached and 0.2 s cached: loose enough not to be flaky, tight enough to catch a lost index or a query per hop (seconds). It is not a full load test. |

Coverage is measured with `pytest-cov --cov-branch` over unit and integration tests combined (`app/` and `scripts/`), with `fail_under = 100`. Result: **146 tests; 100 % of 701 statements and 126 branches**. The e2e suite has 10 tests. The `perf` and `e2e` tests run separately: timing under coverage tracing is meaningless, and e2e runs against processes outside the test runner.
The only exclusions are `if __name__ == "__main__":` guards. Coverage is a floor here, not the goal; the acceptance and property tests carry the real confidence.

## 12. Code layout

```
app/
  config.py             settings (environment variables, .env)
  db.py                 client factories (no clients created at import time)
  main.py               create_app(): lifespan wiring, index creation, middleware
  models.py             Task (unchanged), TaskEvent, DependencyChain, ChainStatus
  repository.py         TaskRepository: get, get_with_ancestors ($graphLookup), apply_event(s)
  chain.py              build_chain(): pure function that walks and classifies a chain
  cache.py              ChainCache (atomic set, precise invalidation) and CircuitBreaker
  service.py            DependencyService: cache-aside around the repository
  routes/tasks.py       existing GET /tasks/{id} plus GET /tasks/{id}/dependencies
  logging_config.py     JSON logging and the request-id middleware
  consumer/processor.py validate -> dead-letter -> apply (with retry) -> invalidate
  consumer/worker.py    Kafka loop: poll -> process -> commit; dead-letter producer; run_worker()
  consumer/__main__.py  entry point (python -m app.consumer), signal handling
scripts/produce_events.py  test events: chain, out-of-order, replay, stale, cycle, invalid, random
tests/unit/            pure logic and fakes, including property tests of build_chain
tests/integration/     real MongoDB, Redis and Kafka (testcontainers); property test; perf
tests/e2e/             acceptance criteria against the running compose stack
Dockerfile, docker-compose.yml, Makefile
```

## 13. Trade-offs at a glance

| Decision | Gain | Cost |
|---|---|---|
| Build the chain at read time (`$graphLookup`) instead of materialising it at write time | Writes do not depend on arrival order; simple and correct | Reads cost O(depth), which the cache offsets |
| Return 200 + `incomplete` instead of an error or hiding the task | The user sees what is known, and the true state is explicit | Clients must read `status` |
| Cache with precise invalidation plus a TTL | Fast hot reads, and reads survive a MongoDB outage | Staleness of up to 60 s in rare races. The members sets use extra memory. |
| A separate consumer process | Independent scaling and failure isolation | One more container to run |
| Idempotency from the natural key, with no dedupe store | Nothing extra to run or fail | Detecting stale events depends on upstream sending `version` (Q2) |
| `CHAIN_MAX_DEPTH` guard | The service cannot be brought down by pathological data | Chains deeper than the cap are truncated (Q4) |

## 14. Diagrams

Each diagram has a Mermaid source in `design/`, with a PNG and a PDF rendered from it under the same name:

| Diagram | Source | Rendered |
|---|---|---|
| Flow: ingestion and reads | [flow-ingestion-and-reads.mmd](flow-ingestion-and-reads.mmd) | [PNG](flow-ingestion-and-reads.png) · [PDF](flow-ingestion-and-reads.pdf) |
| Sequence: out-of-order arrival, replay and outages | [sequence-out-of-order-replay-outages.mmd](sequence-out-of-order-replay-outages.mmd) | [PNG](sequence-out-of-order-replay-outages.png) · [PDF](sequence-out-of-order-replay-outages.pdf) |

The Mermaid code is repeated below so the diagrams render directly on GitHub.

### 14.1 Flow: ingestion and reads

Both paths: ingestion from Kafka to MongoDB (with the dead-letter topic, retries and cache invalidation), and reads through the cache and `$graphLookup`.

```mermaid
flowchart LR
    %% ---------- Write path ----------
    subgraph UPSTREAM["Upstream"]
        P["Customer tools / integrations"]
        S["scripts/produce_events.py"]
    end

    P -->|"JSON event, key = task id"| K[("Kafka: tasks.events (6 partitions)")]
    S -->|"JSON event, key = task id"| K

    subgraph WORKER["Consumer worker (consumer group task-service)"]
        POLL["Poll batch"] --> V{"Valid TaskEvent?"}
        V -->|"no"| DLQ[("Kafka: tasks.events.dlq")]
        V -->|"yes"| CO["Group by task id: same task in order, different tasks concurrently"]
        CO --> UPS["Idempotent upserts by id with version guard"]
        UPS -->|"refused by the store"| DLQ
        UPS -->|"transient error"| RETRY["Backoff and retry, no commit"]
        RETRY --> UPS
        UPS --> CH{"Document changed?"}
        CH -->|"no: duplicate or stale"| COMMIT["Commit offsets"]
        CH -->|"yes"| INV["Invalidate chain:X and members of X (best effort)"]
        INV --> COMMIT
        DLQ --> COMMIT
    end

    K --> POLL
    UPS --> M[("MongoDB taskdb.tasks, unique index on id")]
    INV --> R[("Redis chain cache")]

    %% ---------- Read path ----------
    subgraph API["Task API (stateless, N replicas)"]
        REQ["GET /tasks/id/dependencies"] --> VAL{"Valid id?"}
        VAL -->|"no"| E422["422"]
        VAL -->|"yes"| RC{"Cache hit? (circuit breaker, 50 ms timeout)"}
        RC -->|"hit"| OK["200 chain"]
        RC -->|"miss or Redis down"| G["Find task, then graphLookup ancestors in chunks of 1,000 (5 s limit)"]
        G -->|"Mongo unreachable or too slow"| E503["503 + Retry-After"]
        G -->|"other store error"| E500["500, logged"]
        G -->|"task not found"| E404["404"]
        G --> CL{"Classify chain"}
        CL -->|"complete"| CW["Cache chain and members sets (best effort)"]
        CW --> OK
        CL -->|"incomplete / cycle_detected / truncated"| OKN["200 with status, not cached"]
    end

    U(["Client"]) --> REQ
    RC -.-> R
    CW -.-> R
    G -.-> M
```

### 14.2 Sequence: out-of-order arrival, replay and outages

A task arriving before its dependency, a replayed event, and reads while Redis or MongoDB is unavailable.

```mermaid
sequenceDiagram
    autonumber
    participant UP as Upstream / produce_events.py
    participant K as Kafka tasks.events
    participant C as Consumer worker
    participant M as MongoDB tasks
    participant R as Redis cache
    participant API as Task API
    actor U as User

    Note over UP,C: Out-of-order arrival - F (depends on D) arrives before D
    UP->>K: produce F (parent D), key F
    K->>C: poll batch
    C->>C: validate, group by task id
    C->>M: upsert F by id
    M-->>C: inserted
    C->>R: invalidate chain:F and members:F
    C->>K: commit offset

    U->>API: GET /tasks/F/dependencies
    API->>R: GET chain:F
    R-->>API: miss
    API->>M: find F, then graphLookup from D
    M-->>API: F found (parent D), D not found
    API-->>U: 200 status incomplete, missing_task_id D
    Note right of API: Incomplete chains are never cached

    UP->>K: produce D (root), key D
    K->>C: poll batch
    C->>M: upsert D by id
    M-->>C: inserted
    C->>R: invalidate chain:D and members:D
    C->>K: commit offset

    Note over UP,C: Replay - D delivered again
    UP->>K: produce D (same payload)
    K->>C: poll batch
    C->>M: upsert D by id
    M-->>C: matched 1, modified 0
    C->>C: count as duplicate, skip invalidation
    C->>K: commit offset

    U->>API: GET /tasks/F/dependencies
    API->>R: GET chain:F
    R-->>API: miss
    API->>M: find F, then graphLookup from D
    M-->>API: F, and D (a root)
    API->>R: SET chain:F with TTL, SADD members:D F
    API-->>U: 200 status complete, dependencies D

    Note over API,R: Graceful degradation
    alt Redis unavailable
        API--xR: GET chain:F times out or circuit open
        API->>M: find F, then graphLookup from D
        M-->>API: F, and D (a root)
        API-->>U: 200 status complete (uncached)
    else MongoDB unavailable
        API->>R: GET chain:F
        alt cache hit
            R-->>API: cached chain
            API-->>U: 200 status complete
        else cache miss
            R-->>API: miss
            API--xM: query fails (unreachable or over 5 s)
            API-->>U: 503 with Retry-After
        end
    end
```
