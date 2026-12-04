# Release gate

A pointwise release gate for services that measure reliability with a rolling
error budget. It decides whether a release may ship, keeps the emergency path
open without unfreezing routine releases, drives a local release executor, and
handles the messy realities of monitoring data: late arrival, re-reported
corrections, and permanent gaps.

Everything is standard-library Python 3.11 (no runtime dependencies; PyYAML is
used only if it happens to be installed). Data lives in SQLite.

## Quick start

```bash
# terminal 1 — local release executor
python3 -m gate.executor --port 8090 --state ./executor-state.json

# terminal 2 — the gate
GATE_API_TOKEN=secret \
python3 -m gate.server --port 8080 --config services.yaml --db gate.db \
    --executor-url http://127.0.0.1:8090
```

```bash
# report monitoring samples (bucket-aligned epoch seconds)
curl -s -X POST localhost:8080/v1/samples -H 'authorization: Bearer secret' \
  -d '{"service":"checkout","bucket_start":99600,"kind":"total","value":1000}'
curl -s -X POST localhost:8080/v1/samples -H 'authorization: Bearer secret' \
  -d '{"service":"checkout","bucket_start":99600,"kind":"bad","value":0}'

# ask the budget
curl -s 'localhost:8080/v1/services/checkout/budget?gap_policy=wait' \
  -H 'authorization: Bearer secret'

# create and decide a regular release
curl -s -X POST localhost:8080/v1/releases -H 'authorization: Bearer secret' \
  -d '{"service":"checkout","version":"web-1.4","lane":"regular"}'
curl -s -X POST localhost:8080/v1/releases/<id>/decide -H 'authorization: Bearer secret' -d '{}'

# emergency release must name an incident
curl -s -X POST localhost:8080/v1/releases -H 'authorization: Bearer secret' \
  -d '{"service":"checkout","version":"hotfix","lane":"emergency","incident_id":"INC-77"}'
```

Run the tests and the policy comparison:

```bash
python3 -m pytest tests -q
python3 -m gate.simulate --sweep
python3 examples/scenario.py        # live gate + executor, freeze/hotfix/backfill
```

## How a decision is made

Data is bucketed (`bucket_seconds`) and the budget is evaluated over a rolling
window. For each expected bucket fully inside the window:

* **covered** — both `total` and `bad` present;
* **settling** — missing but still inside the late-arrival grace (`settle_seconds`);
* **hole** — missing and past grace.

`coverage = covered / expected`. Budget arithmetic is
`allowed_bad = (1 - target) * total`, and status is `exhausted` when
`remaining_ratio <= freeze_at`, `warning` at `warning_at`, else `healthy`.
Below `min_events` the window is `unknown`.

Coverage is never fudged: a policy does not erase missing samples to make the
arithmetic look better. It only chooses how a gap affects the *decision*.

### Gap policies

| policy | on settling bucket | on permanent hole | on `unknown` budget |
|---|---|---|---|
| `freeze` (default) | block | block | deny |
| `wait` | pending, retry at the settle deadline | deny | deny |
| `optimistic` | allow | allow | allow |

`wait` holds the release and returns `retry_at` (also sent as `Retry-After`),
then re-decides against the **original window anchor** once the grace has
elapsed. Anchoring is important: without it the window keeps sliding and there
is always one more "settling" bucket, so a waiting decision never terminates.
The hold is capped by `freeze_seconds`.

All choices are made by a pure function of
`(visible samples, config, lane, now, policy, window_end)`, so a decision can be
replayed exactly — see as-of replay below.

### As-of replay

`GET /v1/services/{svc}/budget?as_of=<t>` reconstructs the window as it stood
at time `t`, using the version of each bucket that had been received by then
(`sample_history`). Later corrections do not retroactively change what a past
decision saw, and this is what makes the policy comparison in `simulate.py` and
the tests deterministic.

## Emergency lane isolation

An incident is exactly when the regular lane is most likely frozen. The
emergency lane therefore has:

* its own short window (`emergency_window_seconds`) and zero-error policy
  (`emergency_target`, default 100%), requiring **full coverage** and
  **zero bad events**;
* a mandatory `incident_id` (400 `incident_required` otherwise);
* its own release identity and `deploy-emergency` executor action.

It does **not** read the regular lane's freeze state, and allowing an emergency
release never changes a regular release's status. Two guards keep the lane
honest:

1. **Dispatch guard** — a task may only be (re)submitted if its backing
   decision is still `allowed` and not superseded. Re-deciding a frozen release
   supersedes the old evidence, and `POST /v1/tasks/{id}/retry` then rejects the
   stale task (`409 decision_not_effective`).
2. **Executor lane check** — the executor persists per-command ids and applies
   each command once; a same id with a different body is a `409`. Emergency and
   regular commands are keyed by their own release/decision ids, so one cannot
   impersonate the other.

## Monitoring gaps, late data, and corrections

* **At-least-once ingest.** Replaying an identical sample is a no-op
  (`reason: replay`); a different value is a correction that bumps `revision`
  and is kept in `sample_history`.
* **Late reports** carry `reported_at`; reports older than
  `late_reports_max_age_seconds` are rejected `sample_too_old`.
* **Bucket alignment** is enforced (`misaligned_bucket`) so a stray offset
  cannot silently score zero coverage.
* **Repair / backfill.** `POST /v1/services/{svc}/samples/{bucket}/delete?kind=total|bad`
  removes a sample; re-reporting it works because revisions are monotonic across
  the live table and history. (Deletion is an operator action and audited.)

## Executor receipts

The executor is a separate process (`gate.executor`). Every command carries a
deterministic `receipt_id` derived from the release/decision identity.

* **Retries** use the same `receipt_id`; transient failures (5xx, 408, 429,
  timeouts) are retried with exponential backoff, permanent 4xx are not.
* **Exactly-once apply.** Applied command ids are persisted to disk. A retry
  after a crash between apply and ack is a `duplicate`, not a second deploy
  (`ExecutionState` reloads its index on startup — covered by
  `test_executor_recovers_after_crash`).
* **Receipt intake** in the gate is idempotent too: a replayed receipt returns
  `duplicate: true` without touching the task; the same receipt id with a
  different payload is a `409 receipt_conflict`.
* A failed apply is parked durably (`state: parked`) rather than lost.

## Waiting vs. freezing: the measured trade-off

`simulate.py` replays one ground-truth timeline (services are either safe or
hit by an incident) through all three policies and counts:

* **false blocks** — truth says safe, policy denied/held it;
* **exposure** — truth says unsafe, policy allowed it.

The model deliberately correlates holes with incidents: when a service is
degraded, its metrics pipeline degrades too, so affected late/complete buckets
disproportionately become holes. Blind optimism is most dangerous precisely
then. Default run, 8 seeds per row:

```
 delay  holes |  optimistic fb/ex |  freeze fb/ex |   wait fb/ex
  0.02   0.00 |        0/1        |      3/0      |     2/0
  0.10   0.01 |        0/2        |     12/0      |    10/0
  0.20   0.05 |        0/5        |     16/0      |    12/0
  0.35   0.10 |        0/6        |     16/0      |    13/0
```

Reading it:

* **Optimism** never false-blocks and always finds something to allow — its
  cost is exposure, and exposure only appears when delays/holes are severe
  enough to hide a degraded service. It is the worst choice for a gate whose
  job is to prevent incidents.
* **Freeze** has zero exposure at every severity, but its false blocks rise
  steeply: every merely-late report blocks a safe release. It is correct but
  expensive exactly where monitoring is noisiest.
* **Wait** recovers most of freeze's false blocks on late-but-recoverable
  data, while its exposure stays at zero. The price is latency: the release
  waits up to the settle deadline (bounded by `freeze_seconds`). Permanent
  holes still block (`wait_fallback_freeze:data_holes`), because waiting cannot
  invent data.

The practical recommendation: default to `wait` where release latency of
minutes is acceptable, `freeze` where it is not, and never `optimistic` on the
regular lane. The emergency lane is the pressure valve that makes `freeze`
affordable — a real incident can still ship a fix while routine releases wait
for their data.

`tests/test_simulate.py` asserts these relationships (optimism exposes,
freeze doesn't, wait beats freeze on late data and still blocks holes), so the
qualitative conclusion is regression-tested rather than just printed.

## API summary

| method | path | notes |
|---|---|---|
| GET | `/healthz` | status, counts |
| POST | `/v1/samples` | ingest/correct a bucket sample |
| GET | `/v1/services/{svc}/budget` | `?lane=&gap_policy=&as_of=` |
| POST | `/v1/services/{svc}/samples/{bucket}/delete?kind=` | repair/backfill (audited) |
| POST | `/v1/releases` | create release; emergency needs `incident_id` |
| POST | `/v1/releases/{id}/decide` | 200 decided / 202 pending + `Retry-After` |
| POST | `/v1/tasks/{id}/retry` | resubmit a parked task (refuses superseded decisions) |
| GET | `/v1/releases/{id}` | release, decisions, tasks, receipts |
| POST | `/v1/receipts` | executor receipt intake (idempotent) |
| GET | `/v1/audit?limit=` | append-only audit entries |

Auth: set `GATE_API_TOKEN`; clients send `Authorization: Bearer <token>`.

## Layout

```
gate/
  model.py            domain enums, errors, validation
  config.py           services.yaml loader (PyYAML or built-in parser)
  store.py            SQLite: samples, history, releases, decisions, tasks, receipts, audit
  budget.py           window arithmetic + pure decide()
  executor_client.py  retrying, idempotent HTTP client
  executor.py         local executor process: persistence + exactly-once apply
  server.py           the gate HTTP API and ledger
  http_util.py        tiny router / JSON helpers
  simulate.py         policy comparison against ground truth
tests/                pytest suite (49 tests)
examples/scenario.py  live gate + executor walkthrough
```
