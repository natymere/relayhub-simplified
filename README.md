# RelayHub

RelayHub is a simplified at-least-once webhook delivery learning product.
The current implementation covers simplified milestone S3: bounded concurrency
and backpressure.

The app is a single Spring Boot module. It can register configured local mock
destinations, accept events idempotently, snapshot delivery fields, and write
initial outbox rows in the same PostgreSQL transaction. When
`relayhub.queue.enabled=true`, it publishes delivery-requested outbox rows to
Kafka, consumes them with manual commits, creates durable attempt evidence, and
delivers one HTTP call to the configured mock receiver. Delivery work runs on a
fixed worker pool with a bounded queue; Kafka partitions pause when local
capacity is exhausted, and offsets advance only through contiguous durable
dispositions.

Retries, dead letters, poison Kafka disposition, lease recovery, and load-based
capacity demonstrations are still deferred to later simplified milestones.

## Verification

Use Java 21 or newer when running Maven. The S1 verification uses
Testcontainers PostgreSQL, so Docker must be available.

```sh
mvn -q verify
```

Run the focused S1 durability demo:

```sh
scripts/demo-s1-durable-intake.sh
```

The demo starts a PostgreSQL container, creates a destination and event through
the API, restarts the Spring application context against the same database, and
verifies that the event, delivery snapshot, and outbox state survive.

Run the focused S2 first-delivery demo:

```sh
scripts/demo-s2-first-delivery.sh
```

The demo starts PostgreSQL and Kafka containers, submits an event, publishes the
outbox row, consumes the Kafka record, delivers one HTTP call to the local mock
receiver, and verifies delivery/attempt status.

Run the focused S3 bounded-concurrency demo:

```sh
scripts/demo-s3-bounded-concurrency.sh
```

The demo proves bounded worker concurrency, Kafka pause/resume under saturation,
contiguous offset commits when workers finish out of order, lossless bounded
completion handoff, duplicate-message no-op behavior, and runtime access to the
S3 capacity metrics.

## Local Database Seed

If you have a local PostgreSQL database running, apply the migration and seed a
single configured mock destination:

```sh
scripts/dev-seed.sh
```

The seed command does not create inbound events, deliveries, attempts, or outbox
rows.
