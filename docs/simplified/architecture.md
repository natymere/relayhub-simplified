# Simplified architecture

## Design Target

RelayHub starts as a modular monolith: one Spring Boot application, one
PostgreSQL database, one Kafka cluster, and one controlled mock receiver. The
internal roles are separated by packages, repositories, message contracts, and
named executors rather than by independently deployed JVMs.

This is still a product-shaped system. It accepts events durably, delivers
webhooks asynchronously, records attempts, retries transient failures, dead
letters exhausted or poison work, exposes status, and provides operational
signals. The simplification removes deployment and module sprawl before the core
queue mechanics are understood.

## Product Boundary

The first product supports configured mock destinations only. It is useful for
learning and demonstrations because every important behavior is observable and
repeatable:

- submit an event;
- see durable acceptance;
- observe asynchronous delivery;
- inspect delivery status and attempt history;
- force success, timeout, transient failure, permanent failure, retry
  exhaustion, poison Kafka input, and worker crash recovery;
- measure backlog, saturation, and service time.

It does not accept arbitrary external URLs until SSRF and egress controls are a
deliberate later feature. That is a product boundary, not a shortcut: accepting
arbitrary URLs would add security work that distracts from queue mechanics.

## Module Shape

Preferred shape:

```text
relayhub/
  pom.xml
  src/main/java/com/relayhub/...
  src/test/java/com/relayhub/...
```

Allowed shape if one clean boundary is genuinely helpful:

```text
relayhub-core/   domain records, queue mechanics, repository interfaces
relayhub-app/    Spring Boot wiring, controllers, Kafka, HTTP, schedulers
```

Do not split by runtime role at the start. `api`, `outbox`, `worker`, `retry`,
and `dlq` are packages inside the app, not deployable services.

## Package-By-Feature Layout

```text
com.relayhub
  event/          inbound event API, request hashing, event repository
  destination/    configured mock destinations and snapshot capture
  delivery/       delivery state machine, attempts, claims, status API
  outbox/         outbox table, publisher, publisher recovery
  queue/          Kafka contracts, producer/consumer adapters, offset tracking
  retry/          failure classifier, backoff, due-work scheduler
  dlq/            dead-letter records and dead-letter publication
  mockreceiver/   controlled receiver scenarios used by tests and demos
  observability/  metrics, structured log fields, health checks
  shared/         small stable primitives only when reuse is real
```

The package boundary should reflect the product concept being implemented. For
example, retry classification belongs in `retry`, not in a generic `util`
package. `shared` should stay small; it is for stable primitives such as clock
abstraction or ID generation, not unrelated infrastructure.

## Runtime Roles Inside One Process

| Role | Implementation | Main lesson |
|---|---|---|
| API | Spring MVC controller plus application service | durable intake before async work |
| Outbox publisher | scheduled task with a small named executor | database-to-Kafka handoff |
| Kafka consumer | one poll loop with manual commits | Kafka is transport, not state |
| Delivery workers | fixed-size bounded executor | async work and backpressure |
| Retry scheduler | scheduled scan for due retries | retry by persisted time, not sleep |
| Lease reaper | scheduled recovery of expired in-progress work | crash recovery and duplicate risk |
| Mock receiver | local controlled endpoint | repeatable success and failure cases |

The first implementation can run all roles in one app profile. Tests may start
only the roles they need.

## Lean Data Model

The simplified track favors fewer tables while keeping the important
invariants.

| Table | Purpose |
|---|---|
| `inbound_events` | accepted client event, idempotency key, and request hash |
| `destinations` | configured local mock destinations and enabled state |
| `deliveries` | one event-to-destination obligation, current state, lease fields, retry time, attempt count, and immutable snapshot columns |
| `delivery_attempts` | one row for each outbound HTTP attempt, including `RUNNING`, terminal, and `ABANDONED` outcomes |
| `outbox_messages` | database-to-Kafka publication obligations with lease and publish retry metadata |
| `dead_letters` | terminal failed deliveries and poison Kafka records |
| `invalid_kafka_messages` | durable disposition for malformed or semantically invalid records |

The production-shaped split between delivery jobs, snapshots, and replay runs is
deferred. In the simplified model, snapshot fields live on `deliveries`:
destination URL, payload bytes or canonical payload JSON, payload hash, signing
version, and receiver idempotency key. Retries always use those stored fields.

Replay is deferred because it is a history and policy feature. It becomes easier
to teach after the learner already understands initial enqueue, attempts,
retry, dead letter, and lease recovery.

## Delivery State Machine

Use a compact state machine:

| State | Meaning | Allowed next state |
|---|---|---|
| `PENDING` | delivery should be published or consumed for work | `IN_PROGRESS`, `CANCELLED` |
| `IN_PROGRESS` | a worker lease owns the delivery and an attempt may be running | `SUCCEEDED`, `RETRY_WAITING`, `FAILED_PERMANENT`, `DEAD_LETTERED`, `PENDING`, `CANCELLED` |
| `RETRY_WAITING` | next retry time is persisted | `PENDING`, `CANCELLED` |
| terminal | `SUCCEEDED`, `FAILED_PERMANENT`, `DEAD_LETTERED`, `CANCELLED` | none |

`IN_PROGRESS` contains `locked_by`, `lock_token`, `lock_expires_at`, and
`version`. A worker starts an attempt in a short transaction that claims the
delivery and inserts a `RUNNING` attempt row. HTTP begins only after that
transaction commits. Completion updates include the token and version. If the
update affects zero rows, the worker lost ownership and must not force a result.

When the lease reaper recovers an expired `IN_PROGRESS` delivery with a running
attempt, it marks that attempt `ABANDONED`. This keeps the unknown external
outcome visible and explains why a later retry may produce a duplicate receiver
call.

## Queue Contract

The core queue path is:

1. API transaction inserts `inbound_events`, `deliveries`, and
   `outbox_messages`.
2. Outbox publisher claims due `outbox_messages`, publishes immutable Kafka
   records outside the transaction, then marks them `PUBLISHED`.
3. Kafka consumer reads `relayhub.delivery.requested.v1` records and reserves
   local capacity before handing work to the delivery executor.
4. Worker resolves authoritative delivery state in PostgreSQL, claims the row,
   inserts a running attempt, performs one HTTP call outside a transaction, then
   completes the attempt and delivery through a fenced update.
5. Retry scheduler turns due `RETRY_WAITING` rows back into `PENDING` and writes
   replacement outbox messages.
6. Exhausted or permanent failures create `dead_letters` and publish
   `relayhub.delivery.deadlettered.v1` through the outbox.

The initial retry policy is configurable and defaults to three total attempts.
Backoff starts at one second, doubles per failed attempt, is capped at thirty
seconds, and applies equal jitter between fifty and one hundred percent of the
capped delay. Connection failures, timeouts, `429`, and `503` are retryable.
Other non-2xx responses are permanent.

A permanent response retains delivery state `FAILED_PERMANENT` while still
creating dead-letter evidence. Retry exhaustion and exhausted lease recovery use
`DEAD_LETTERED`. Both terminal paths write the dead-letter row and Kafka outbox
obligation in the same transaction as the delivery and attempt transition.

Kafka messages contain identifiers and versioned metadata. They do not contain
the full business truth required to decide whether an attempt should occur.

## Product API Surface

Keep the API small but usable:

- `POST /destinations` for configured mock destinations only;
- `POST /events` for durable event submission;
- `GET /events/{eventId}` for event-level status;
- `GET /deliveries/{deliveryId}` for delivery state and attempts;
- `GET /health` and readiness endpoints for local operation.

Tenant authorization, arbitrary destination registration, secret rotation, and
replay APIs are later product features. They should not be built accidentally as
part of the first queue-learning product.

## Lean Kafka Topics

Start with two topics:

| Topic | Purpose | Key |
|---|---|---|
| `relayhub.delivery.requested.v1` | tells workers to inspect one delivery row | `delivery_id` |
| `relayhub.delivery.deadlettered.v1` | records terminal failed or poison work | `delivery_id` or source topic-partition-offset |

Use manual consumer commits. Milestones may begin with sequential processing per
partition. When worker concurrency is introduced, add a small contiguous-offset
coordinator so offset `n + 1` cannot be committed before offset `n` has a
durable disposition.

Malformed or semantically invalid requested records are identified by source
topic, partition, and offset. Their invalid disposition, dead-letter row, and
DLQ outbox message commit together. The diagnostic record stores a reason code,
not the unrestricted Kafka value.

## Threading And Backpressure

Use named, bounded executors:

| Executor | Bound |
|---|---|
| `relayhub-outbox-publisher` | small fixed pool or single scheduled worker |
| `relayhub-kafka-consumer` | one poll thread per consumer instance |
| `relayhub-delivery-worker` | fixed thread count plus bounded queue |
| `relayhub-retry-scheduler` | single scheduled worker |
| `relayhub-lease-reaper` | single scheduled worker |

When the delivery executor is full, the consumer pauses partitions and keeps
polling briefly enough to retain group membership. It does not create claims
that exist only in memory.

The same modular monolith can later run as multiple identical replicas. That
horizontal scaling model is valid only because PostgreSQL fences delivery
claims, Kafka partitions distribute transport records, and local executors have
visible bounds.

## Minimum Productization

The simplified product is not production-complete, but it should be
productionized enough to operate locally and reason about failure:

- deterministic configuration for thread counts, queue size, attempt timeout,
  max attempts, and retry backoff;
- health and readiness checks for PostgreSQL and Kafka;
- graceful shutdown that stops intake and leaves unfinished work recoverable;
- structured logs with event, delivery, attempt, topic, partition, and offset
  identifiers;
- metrics for accepted events, attempts, outcomes, retries, dead letters,
  outbox backlog, oldest pending age, worker saturation, queue depth,
  in-flight deliveries, and paused partitions;
- repeatable Docker Compose and script-driven demos.

The Kafka lag gauge is consumer-position lag. It describes broker records the
consumer has not fetched yet; it does not include records already handed to the
bounded local queue, leased deliveries, running HTTP attempts, or persisted
retry waits. Capacity decisions therefore combine sustained oldest-pending age
with worker saturation and use Kafka lag as supporting evidence.

## Deferred Production Concerns

These are intentionally deferred until the queue mechanics are demonstrable:

- arbitrary external destination URLs;
- full SSRF and DNS-rebinding protection;
- multi-tenant authorization;
- production secret rotation;
- replay with original/current snapshot choices;
- multi-service deployment;
- Kubernetes autoscaling;
- circuit breaker registries;
- distributed tracing and dashboard polish.
