# Simplified gates and assurance checklist

## Gate Philosophy

A simplified milestone is not done because code exists. It is done when the
mechanic can be demonstrated, tested, and explained without relying on hidden
enterprise infrastructure.

This file is the simplified track's assurance matrix. Do not create a separate
matrix unless a future milestone adds enough scope that these gates stop being
reviewable.

Every gate should answer four questions:

1. What state changed durably?
2. What can crash at this point?
3. What duplicate, delay, or loss condition is still possible?
4. What would a user or operator observe?

## Project Shape Gate

RelayHub remains a modular monolith until a later explicit decision changes
that.

Evidence required:

- one Spring Boot application module, or at most `core` plus `app`;
- feature packages instead of deployable-role modules;
- no new `apps/*` and `libs/*` runtime split;
- named executors for async roles;
- no unbounded executor or unbounded queue.

What breaks if this gate is ignored: the learner must debug classpath,
configuration, and deployment boundaries before understanding queue boundaries.

## Product Slice Gate

Each implementation milestone must leave the product in a coherent state.

Evidence required:

- the API surface for the milestone is usable or explicitly documented as not
  active yet;
- status endpoints or test queries can show the durable state created by the
  milestone;
- a local demo or focused integration test proves the new behavior;
- deferred production concerns are named instead of half-implemented.

What breaks if this gate is ignored: the project becomes a set of isolated
mechanisms that compile but do not behave like a working delivery product.

## Queue Gate

Accepted work must survive process restart and Kafka outage.

Evidence required:

- API transaction writes business state and an outbox message together;
- Kafka publication happens only from the outbox publisher;
- Kafka messages carry identifiers, not authoritative business state;
- duplicate Kafka messages resolve through PostgreSQL state;
- a crash after API commit does not lose the delivery.

What breaks if this gate is ignored: direct Kafka publishing can lose accepted
work or publish work that the database does not know about.

## Attempt Evidence Gate

An outbound HTTP call must have durable attempt evidence before it starts.

Evidence required:

- worker claim and `RUNNING` attempt creation happen in one short transaction;
- HTTP starts only after that transaction commits;
- attempt completion is fenced by delivery ID, token, and version;
- expired running attempts become `ABANDONED` rather than disappearing;
- one platform attempt makes exactly one HTTP call.

What breaks if this gate is ignored: a crash after sending HTTP can leave no
record that the receiver may already have seen a side effect.

## Retry Gate

Retries are durable, bounded, and visible.

Evidence required:

- retryable outcomes are classified explicitly;
- retry time is stored in PostgreSQL;
- backoff is capped and jittered;
- a scheduler re-enqueues due work through the outbox;
- no worker thread sleeps until the retry is due.

What breaks if this gate is ignored: sleeping workers waste concurrency, retries
disappear on restart, or retry storms overload the receiver.

## DLQ Gate

Dead letters are terminal evidence, not just logs.

Evidence required:

- exhausted delivery creates a `dead_letters` row;
- dead-letter Kafka publication uses the outbox;
- poison Kafka records have a durable invalid-message disposition;
- reprocessing the same poison source offset is idempotent;
- DLQ records exclude secrets, signatures, and unrestricted payloads.

What breaks if this gate is ignored: poison records either block the queue
forever or disappear without enough evidence to investigate.

## Async And Concurrency Gate

Concurrent processing must increase throughput without making loss invisible.

Evidence required:

- bounded worker executor and queue;
- consumer pauses when capacity is exhausted;
- delivery claim uses token/version fencing;
- completion order cannot force non-contiguous Kafka commits;
- stale worker updates affect zero rows.

What breaks if this gate is ignored: one slow attempt can hide memory growth,
lost offsets, or stale workers overwriting recovered state.

## Autoscaling Signal Gate

Autoscaling is learned as a capacity problem before it becomes Kubernetes YAML.

Evidence required:

- metrics for Kafka lag, oldest pending age, queue depth, in-flight work,
  attempt duration, worker saturation, retry backlog, and DLQ count;
- load script with arrival rate above, near, and below processing capacity;
- documented reasoning that relates worker count, average service time, and
  throughput;
- explanation of why Kafka lag alone misses leased, queued, running, or
  retry-waiting work.

What breaks if this gate is ignored: scaling reacts to the wrong signal and can
add replicas while the real bottleneck is the database, receiver, or local
worker pool.

## Product Readiness Gate

The simplified product must be operable locally without manual database repair.

Evidence required:

- Docker Compose starts PostgreSQL, Kafka, and the app;
- health and readiness checks distinguish app liveness from dependency
  readiness;
- graceful shutdown leaves unfinished work recoverable;
- structured logs and metrics avoid secrets, signatures, authorization headers,
  and full payloads;
- scripts demonstrate success, retry, dead letter, recovery, saturation, and
  duplicate submission.

What breaks if this gate is ignored: the system may teach the mechanics in unit
tests but fail as a usable working product.

## Failure Honesty Gate

The system must name the duplicate and ambiguous cases directly.

Evidence required:

- docs state that external delivery is at least once;
- stable receiver idempotency key is sent on every attempt;
- crash after HTTP success before result persistence is demonstrated or tested;
- retry after timeout is classified as ambiguous;
- no documentation claims exactly-once webhook delivery.

What breaks if this gate is ignored: the design teaches the wrong mental model.
A job queue can make work durable and recoverable, but it cannot make an
external HTTP side effect atomic with a database update.

## Milestone Closure Checklist

Before closing any simplified milestone:

- run the smallest relevant automated tests;
- run or update the local demo command for the milestone;
- inspect the diff for module sprawl and hidden infrastructure;
- update the simplified docs when the mechanic or gate changes;
- record deferred production concerns instead of silently implementing them.
