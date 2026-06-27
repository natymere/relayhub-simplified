# S1 evidence - Foundation And Durable Intake

## Product state

S1 implements one Spring Boot application module with feature packages under
`com.relayhub`. The app accepts configured mock destinations only, accepts
events through `POST /events`, stores idempotency state, creates one delivery
per matching enabled destination, snapshots delivery fields, and writes one
`DELIVERY_REQUESTED` outbox row per delivery in the same database transaction.

Kafka publication, Kafka consumption, outbound HTTP, retry scheduling, DLQ
records, worker executors, and arbitrary external destination URLs remain
deferred to later simplified milestones.

## Durable state changed

- `inbound_events` stores tenant idempotency keys, request hashes, event type,
  canonical payload JSON, status, and creation time.
- `destinations` stores configured mock receiver paths, resolved local URLs,
  subscribed event types, enabled state, and signing metadata.
- `deliveries` stores the delivery obligation, current status, future lease
  fencing fields, immutable destination and payload snapshot fields, payload
  hash, and receiver idempotency key.
- `delivery_attempts` is present with attempt-number and status constraints for
  future worker evidence.
- `outbox_messages` stores database-to-Kafka publication obligations, with a
  unique logical dedupe key.

## Crash boundary

After `POST /events` returns, the inbound event, delivery snapshot, and outbox
row have committed together. If the process crashes after the API transaction,
accepted work remains visible in PostgreSQL and the future S2 outbox publisher
can publish the transport signal later.

Kafka is not active in S1, so no broker acknowledgement or offset boundary is
part of this milestone.

## Duplicate, delay, and loss conditions

Duplicate event submission with the same tenant idempotency key and same
canonical request hash returns the original event result. The same tenant
idempotency key with a different canonical request hash returns `409 Conflict`.

Delivery is delayed after S1 because no outbox publisher or worker exists yet.
That delay is intentional: S1 proves accepted work is durable before S2 adds the
Kafka queue and first delivery path.

## User/operator visibility

Users can inspect accepted events with `GET /events/{eventId}` and deliveries
with `GET /deliveries/{deliveryId}`. Responses expose durable IDs, delivery
status, outbox status, snapshot URL, payload hash, receiver idempotency key, and
attempt history.

## Verification

Command:

```sh
mvn -q verify
```

Evidence covered:

- clean Flyway migration on PostgreSQL;
- repository tests for delivery status constraints, attempt numbering, active
  lease token/version fencing, and outbox uniqueness;
- API test for durable event submission, idempotent replay, conflicting
  idempotency `409 Conflict`, status endpoints, and mock-destination-only
  registration;
- restart durability test proving accepted work survives application context
  restart against the same PostgreSQL database.

Focused demo:

```sh
scripts/demo-s1-durable-intake.sh
```
