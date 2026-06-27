# S3 evidence - Bounded Concurrency And Backpressure

## Product state

S3 adds bounded local delivery concurrency to the S2 Kafka delivery path. The
app still runs as one Spring Boot module, but Kafka consumption now hands work to
a named `relayhub-delivery-worker` executor with a fixed thread count and a
bounded queue.

The Kafka poll thread reserves local capacity before submitting a delivery task.
When capacity is exhausted, assigned partitions are paused and the consumer keeps
polling so group membership is retained. Worker completions are reported back to
the poll thread through a bounded blocking handoff. The handoff applies
backpressure instead of discarding completion state. The poll thread commits
Kafka offsets only after durable disposition and only in contiguous partition
order.

Retries, DLQ records, poison Kafka disposition, lease reaping, Docker Compose,
and load/capacity scripts remain deferred to later simplified milestones.

## Durable state changed

- `deliveries` and `delivery_attempts` keep the S2 claim-before-HTTP behavior:
  the worker creates a `RUNNING` attempt in a short transaction before the HTTP
  request starts.
- Attempt completion remains fenced by delivery ID, lock token, and version.
  Stale completion updates affect zero rows and do not overwrite the current
  delivery state.
- Kafka offsets are not business state. The new offset coordinator only decides
  which transport offsets can be committed after PostgreSQL already contains the
  claim, terminal result, or durable no-op.
- A message referencing a missing delivery is not a durable no-op. The partition
  remains paused and uncommitted until S4 adds persisted invalid-message
  disposition.

## Crash and concurrency boundary

Concurrent workers can finish out of order. If offset `n + 1` completes before
offset `n`, the coordinator withholds the commit until `n` also has a durable
disposition. This preserves partition-local contiguous commits while allowing
multiple HTTP attempts to run concurrently.

When the worker executor has no remaining running or queued capacity, the
consumer pauses assigned partitions instead of accepting more records into
untracked memory. Records fetched but not submitted are sought back to their
source offsets before the partition is paused.

The completion queue has the same bound as local execution capacity. A worker
blocks while handing off its result if that queue is full, so it retains its
capacity reservation and cannot admit replacement work before the poll thread
records the completion.

## User/operator visibility

Users still inspect delivery state and attempt history through
`GET /deliveries/{deliveryId}`. Operators can observe S3 capacity behavior
through Micrometer meters:

- `relayhub.delivery.worker.threads`;
- `relayhub.delivery.queue.depth`;
- `relayhub.delivery.inflight`;
- `relayhub.delivery.handoff.rejections`;
- `relayhub.kafka.paused.partitions`.

## Verification

S2 closure was checked before S3 implementation:

```sh
mvn -q verify
scripts/demo-s2-first-delivery.sh
```

S3 adds tests for:

- out-of-order offset completion and contiguous commit withholding;
- broker-level proof that a later finished offset does not commit past an
  earlier running offset;
- stale fenced attempt completion updating zero rows;
- slow-receiver saturation with two worker threads and one queued handoff;
- Kafka pause under exhausted local capacity;
- fifty rapid duplicate requested-delivery records resolving through PostgreSQL
  state without losing completion notifications;
- a missing delivery ID producing no commit-authorizing result;
- metric availability through `/actuator/metrics` for worker threads, queue
  depth, in-flight work, rejections, and paused partitions.

S3 closure verification completed successfully on 2026-06-27 with Java 21:

```sh
mvn -q verify
scripts/demo-s2-first-delivery.sh
scripts/demo-s3-bounded-concurrency.sh
```

`mvn -q verify` ran 15 tests with zero failures, errors, or skips. Both focused
demo scripts passed against Testcontainers PostgreSQL and Kafka.
