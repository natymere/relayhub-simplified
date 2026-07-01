# S5 evidence - Product Readiness And Capacity

## Product state

S5 keeps RelayHub as one Spring Boot application and makes the completed queue
mechanics operable as a local product. Configuration is bound through one typed
contract and rejects unsafe duration, batch, and local-capacity relationships
at startup.

Docker Compose starts PostgreSQL 16, Kafka 3.8, and the Java 21 application.
Liveness reports the process state independently of dependencies. Readiness
requires PostgreSQL and, when queue processing is enabled, a bounded Kafka
cluster metadata check.

## Shutdown and recovery

Spring graceful shutdown stops new HTTP intake. The Kafka poller has the highest
internal lifecycle phase and stops before the bounded worker executor drains.
Background outbox, retry, lease-recovery, and metric roles stop afterward.

Shutdown does not clear a delivery lease speculatively. Work that never started
remains `PENDING`; work interrupted after its durable claim retains
`IN_PROGRESS` and its `RUNNING` attempt until the existing lease reaper marks
the attempt `ABANDONED`. That recovery can produce a duplicate external call,
so the stable receiver idempotency key remains required.

`GracefulShutdownIntegrationTest` exercises this boundary directly: it starts a
durable attempt inside the bounded executor, forces the shutdown timeout,
verifies that the claim and `RUNNING` attempt remain, then proves that lease
recovery marks the attempt `ABANDONED`, returns the delivery to `PENDING`,
preserves the receiver idempotency key, and creates one next-attempt outbox row.

## Operational evidence

Flyway V3 adds only `deliveries_pending_age_idx`, a partial index supporting the
oldest-pending gauge. No business table or state constraint changes.

Database-backed gauges expose pending count, oldest pending age, retry backlog,
outbox backlog, and dead-letter count. Process metrics expose accepted events,
attempt duration and outcome, retry decisions, queue depth, in-flight work,
worker saturation, rejected handoffs, paused partitions, and Kafka
consumer-position lag.

Metric tags use fixed outcome values. They do not use event, delivery, attempt,
tenant, topic-partition-offset, URL, or reason text as tags. Structured logs use
identifiers as fields while excluding payloads, destination URLs, authorization
headers, signatures, secret references, and receiver idempotency keys.

Kafka position lag is intentionally not treated as complete business backlog:
it excludes work already queued locally, leased, running, or waiting for a
persisted retry. A later horizontal-scaling policy should require sustained
oldest-pending age together with worker saturation, using Kafka lag only as
corroborating evidence.

## Verification

Closure commands:

```sh
JAVA_HOME=/Library/Java/JavaVirtualMachines/temurin-21.jdk/Contents/Home mvn -q verify
scripts/demo-s1-durable-intake.sh
scripts/demo-s2-first-delivery.sh
scripts/demo-s3-bounded-concurrency.sh
scripts/demo-s4-reliability.sh
scripts/demo-s5-local-product.sh
scripts/demo-s5-capacity.sh
git diff --check
```

The capacity demo writes machine-specific observations to
`target/s5-capacity-report.json`. Its measured throughput is evidence for that
run, not a production capacity guarantee or a result transferable to other
hardware.

Final implementation verification on 2026-07-01:

- the Java 21 Maven suite passed 48 tests across 22 test classes with zero
  failures, errors, or skips;
- focused configuration, health, metrics, logging, shutdown, and migration
  tests passed;
- `docker compose config`, S5 shell syntax, Python syntax, and
  `git diff --check` passed;
- the S1 durability, S2 first-delivery, S3 bounded-concurrency, and S4
  reliability demos passed;
- the isolated S5 local-product demo passed success, duplicate submission,
  retry, dead letter, readiness, metrics, graceful stop/start, and durable
  restart checks;
- the isolated S5 capacity demo passed all three calibrated phases.

The final capacity run measured a mean attempt time of `0.262 s` with four
workers and estimated local throughput of `15.27 deliveries/s`. The
under-capacity phase submitted `7.67/s` and the stable phase submitted `13.83/s`;
both recorded zero oldest-pending-age growth. The over-capacity phase submitted
`23.00/s`, grew PostgreSQL pending backlog to `45`, reached `1.0` local
saturation, increased oldest-pending age, and only later showed Kafka lag of
`7`. This run therefore demonstrates both the capacity boundary and why Kafka
lag alone is a delayed, incomplete scaling signal.

All 48 JUnit test methods contain inline explanations of what they prove and why
the behavior matters. `docs/simplified/test-cases.md` provides the corresponding
assurance index.

Both S5 demos create a unique Compose project by default and remove only their
isolated temporary volume. They do not delete the normal local-product volume.

## Gate reassessment

| Gate | Result | Evidence |
|---|---|---|
| Project Shape | Pass | One Maven/Spring Boot module; feature packages; named role threads; fixed delivery pool and bounded handoff/completion queues. |
| Product Slice | Pass | Compose local-product demo exercises the usable API, status queries, success, retry, dead letter, metrics, and restart durability. |
| Queue | Pass | Intake transaction/outbox tests, S1 restart demo, S2 delivery demo, and duplicate Kafka no-op coverage preserve PostgreSQL authority. |
| Attempt Evidence | Pass | Repository and S2 tests prove `RUNNING` evidence before HTTP, one HTTP call per attempt, fenced completion, and `ABANDONED` recovery. |
| Retry | Pass | Classifier, capped jittered backoff, persisted retry transition, scheduler, and S4 end-to-end retry tests pass without worker retry sleeps. |
| DLQ | Pass | Delivery exhaustion, permanent failure, poison-message idempotency, safe diagnostic shape, and outbox-backed DLQ publication tests pass. |
| Async And Concurrency | Pass | Fixed bounded executor, pause/resume, rejection metrics, token/version fencing, and contiguous offset tests pass. |
| Autoscaling Signal | Pass | All required metrics exist; calibrated under/stable/over phases pass; docs and measured report explain throughput and incomplete Kafka lag. |
| Product Readiness | Pass | Compose, probes, safe structured telemetry, isolated demos, durable shutdown recovery, saturation, retry, DLQ, and duplicate scenarios pass. |
| Failure Honesty | Pass | At-least-once semantics, ambiguous timeout behavior, stable receiver key, stale completion fencing, and duplicate risk are documented and tested. |
| Milestone Closure | Pass | Java 21 suite, S1-S5 demos, static checks, diff inspection, documentation update, and deferred-work record are complete. |

## Deferred work

Kubernetes, HPA policy, dashboards, production alerts, arbitrary external
destinations, SSRF controls, tenant authorization, secret-provider integration,
tracing, and multi-service deployment remain deferred.
