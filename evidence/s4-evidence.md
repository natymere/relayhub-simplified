# S4 evidence - Retries, DLQ, And Recovery

## Product state

S4 adds the durable failure paths to the bounded S3 worker. Connection failure,
timeout, HTTP `429`, and HTTP `503` move a delivery to `RETRY_WAITING` while
attempts remain. Retry time is stored in PostgreSQL; a named scheduler later
returns due work to `PENDING` and writes a new delivery-requested outbox message.
No delivery worker sleeps until retry time.

Permanent failures and exhausted work create one `dead_letters` row and one
logical `relayhub.delivery.deadlettered.v1` outbox message. Malformed or
semantically invalid requested records similarly create an idempotent
`invalid_kafka_messages` disposition, database dead letter, and DLQ outbox
message before their source offset becomes committable.

## Durable state and crash boundaries

- Attempt completion remains fenced by delivery ID, lease token, and version.
- Retry, permanent failure, and exhaustion transactions update the attempt and
  delivery together; terminal transactions also insert dead-letter and outbox
  evidence.
- Due-retry scans and lease-recovery scans use bounded batches with
  `FOR UPDATE SKIP LOCKED`.
- An expired running attempt becomes `ABANDONED`. Work is immediately
  re-enqueued when its attempt budget remains; otherwise it is dead-lettered.
- Outbox publishers reclaim expired leases atomically. A stale publisher token
  cannot mark or release the reclaimed row.
- A timeout or crash after receiver success remains ambiguous. Recovery may
  produce another external call, but every attempt carries the same stable
  receiver idempotency key.

## Database evidence

Flyway V2 adds:

- `invalid_kafka_messages`, unique by source topic, partition, and offset;
- `dead_letters`, constrained to exactly one delivery or invalid-message source;
- one-running-attempt uniqueness;
- coherent delivery lease and retry-time state checks;
- due-retry and expired-lease indexes.

DLQ payloads contain identifiers, reason codes, source coordinates, and
timestamps. They exclude webhook payloads, destination secrets, authorization
headers, and signatures.

## Verification

S4 is covered by focused tests for classification, jittered capped backoff,
transactional failure transitions, due scheduling, poison disposition, DLQ
publication, timeout ambiguity, lease recovery, and stale-token fencing.

Closure commands:

```sh
JAVA_HOME=/Library/Java/JavaVirtualMachines/temurin-21.jdk/Contents/Home mvn -q verify
scripts/demo-s1-durable-intake.sh
scripts/demo-s2-first-delivery.sh
scripts/demo-s3-bounded-concurrency.sh
scripts/demo-s4-reliability.sh
git diff --check
```

Closure verification completed successfully on 2026-06-27 with Java 21. The
Maven suite ran 34 tests with zero failures, errors, or skips. The S1, S2, S3,
and S4 demo scripts all passed, and `git diff --check` reported no whitespace
errors.

S5 Docker Compose, readiness, graceful-shutdown hardening, load scripts, and
capacity evidence remain deferred.
