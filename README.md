# RelayHub

RelayHub is a simplified at-least-once webhook delivery learning product.
The current implementation covers simplified milestone S5: local product
readiness and capacity evidence.

The app is a single Spring Boot module. It can register configured local mock
destinations, accept events idempotently, snapshot delivery fields, and write
initial outbox rows in the same PostgreSQL transaction. When
`relayhub.queue.enabled=true`, it publishes delivery-requested outbox rows to
Kafka, consumes them with manual commits, creates durable attempt evidence, and
delivers one HTTP call to the configured mock receiver. Delivery work runs on a
fixed worker pool with a bounded queue; Kafka partitions pause when local
capacity is exhausted, and offsets advance only through contiguous durable
dispositions. Retryable outcomes wait durably in PostgreSQL before a scheduler
re-enqueues them through the outbox. Exhausted and permanent failures create
inspectable dead-letter evidence, malformed Kafka records receive an idempotent
durable disposition, and expired delivery or outbox leases are recoverable.

Validated bounds reject unsafe runtime relationships at startup. Docker Compose
starts PostgreSQL, Kafka, and the application; Actuator exposes separate
liveness and dependency readiness. Shutdown stops Kafka intake before draining
the bounded worker executor, leaving unfinished database leases recoverable.
Structured logs omit payloads and secrets, while low-cardinality metrics expose
database backlog, local saturation, attempt duration, and Kafka position lag.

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

Run the focused S4 reliability demo:

```sh
scripts/demo-s4-reliability.sh
```

The demo proves persisted retry scheduling, retry exhaustion, permanent-failure
DLQ evidence, timeout ambiguity with a stable receiver idempotency key, poison
Kafka disposition, and delivery/outbox lease recovery.

Run the local S5 product demo:

```sh
scripts/demo-s5-local-product.sh
```

It verifies the S4 recovery scenarios, starts the full Compose product, checks
readiness, and demonstrates success, idempotent duplicate submission, retry,
dead-letter evidence, operational metrics, and restart durability. By default,
the demo uses a unique Compose project and deletes only that isolated project's
temporary volume.

Run the calibrated S5 capacity demo:

```sh
scripts/demo-s5-capacity.sh
```

The script waits for completed warm-up deliveries, measures mean attempt time,
estimates local capacity as worker count divided by mean service time, then
asserts under-capacity, stable near-capacity, and over-capacity behavior. It uses
an isolated Compose project and writes the sampled report to
`target/s5-capacity-report.json`.

## Local Operation

Start the product and idempotently seed the local success, retry, permanent
failure, and retry-exhaustion destinations:

```sh
scripts/start-local.sh
```

Start from an empty PostgreSQL volume:

```sh
scripts/start-local.sh --clean
```

The script leaves all services running. Use `--no-seed` when only the
infrastructure and application are required.

Submit a seeded success event:

```sh
curl -fsS -X POST http://localhost:8080/events \
  -H 'Content-Type: application/json' \
  -d '{
    "tenantId":"11111111-1111-1111-1111-111111111111",
    "idempotencyKey":"local-demo-1",
    "eventType":"demo.success",
    "payload":{"invoiceId":"invoice-1001"}
  }'
```

Use `demo.retry`, `demo.permanent`, or `demo.exhausted` with a new idempotency
key to exercise the other seeded outcomes.

The equivalent unseeded Compose command is:

```sh
docker compose up --build -d --wait
```

Operational endpoints:

- liveness: `http://localhost:8080/actuator/health/liveness`;
- readiness: `http://localhost:8080/actuator/health/readiness`;
- metric catalog: `http://localhost:8080/actuator/metrics`.

Stop it and remove local durable data:

```sh
docker compose down -v
```

Normal logs use structured JSON. Set `RELAYHUB_LOG_FORMAT` only to another
Spring Boot-supported structured format; do not switch demos to request-body
logging.

## Local Database Seed

If you have a local PostgreSQL database running, apply the migration and seed a
single configured mock destination:

```sh
scripts/dev-seed.sh
```

The seed command does not create inbound events, deliveries, attempts, or outbox
rows.
