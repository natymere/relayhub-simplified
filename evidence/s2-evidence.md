# S2 evidence - Kafka Queue And First Delivery

## Product state

S2 adds the first asynchronous delivery path. The app can publish
`DELIVERY_REQUESTED` outbox rows to Kafka, consume
`relayhub.delivery.requested.v1`, claim one pending delivery, create a
`RUNNING` attempt, call the configured mock receiver once, complete the attempt,
and expose the final delivery state through `GET /deliveries/{deliveryId}`.

The implementation remains one Spring Boot module with feature packages under
`com.relayhub`. Kafka and worker roles are enabled with
`relayhub.queue.enabled=true`, so S1 durable-intake tests can still run without a
broker.

Retries, DLQ records, poison Kafka disposition, bounded worker pools,
pause/resume backpressure, lease reaping, Docker Compose, and capacity evidence
remain deferred to later simplified milestones.

## Durable state changed

- `outbox_messages` rows are claimed with a publisher lease token, published to
  Kafka outside the database transaction, and marked `PUBLISHED` only after
  broker acknowledgement.
- `deliveries` moves from `PENDING` to `IN_PROGRESS` to `SUCCEEDED` for the
  success path.
- `delivery_attempts` receives a `RUNNING` row before HTTP starts and a terminal
  `SUCCEEDED` update after HTTP returns.

## Crash boundary

The outbox row remains logically `PENDING` while it is being sent to Kafka. If
the process crashes after Kafka acknowledges the record but before RelayHub marks
the outbox row `PUBLISHED`, the row can be published again after the publisher
lease expires. That can duplicate the Kafka transport signal, but it does not
lose the publication obligation.

The worker claim and `RUNNING` attempt insert happen in one short database
transaction. HTTP begins only after that transaction commits. The mock receiver
test records that it can see the `IN_PROGRESS` delivery and the `RUNNING`
attempt while handling the HTTP request.

## Duplicate, delay, and loss conditions

Kafka remains transport, not business truth. Duplicate requested-delivery records
resolve through PostgreSQL state: a delivery that is no longer `PENDING` becomes
a durable no-op for the consumer.

External delivery is at least once. A receiver can still see a duplicate in an
ambiguous future failure case, so the worker sends the stable
`RelayHub-Receiver-Idempotency-Key` header on every attempt.

## User/operator visibility

Users can inspect the delivery status and attempt history with
`GET /deliveries/{deliveryId}`. For the S2 success path, the endpoint shows
`SUCCEEDED`, `PUBLISHED` outbox status, one attempt, HTTP status `204`, and the
stable receiver idempotency key.

The local mock receiver stores received requests for tests and exposes a safe
readback endpoint at `GET /mock/received` that omits the full payload.

## Verification

Command:

```sh
mvn -q verify
```

Evidence covered:

- S1 durable intake and repository invariant tests still pass;
- S2 integration test starts PostgreSQL and Kafka containers;
- a submitted event reaches the mock receiver asynchronously;
- one platform attempt makes one HTTP call;
- the receiver-visible idempotency key is sent;
- the receiver sees the committed `RUNNING` attempt during HTTP handling;
- delivery status becomes `SUCCEEDED`, attempt status becomes `SUCCEEDED`, and
  outbox status becomes `PUBLISHED`.

Focused demo:

```sh
scripts/demo-s2-first-delivery.sh
```
