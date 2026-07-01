# Learning map

## Reading Order

Learn the system in this order:

1. durable queue;
2. Kafka transport;
3. worker concurrency;
4. retries;
5. DLQ;
6. recovery and duplicate handling;
7. capacity and autoscaling signals.

This order matters because each concept depends on the previous one. For
example, retry is only meaningful after work is durable, and autoscaling is only
meaningful after concurrency has explicit bounds.

## Queue

RelayHub uses three queue layers on purpose:

| Layer | Form | Product question | Lesson |
|---|---|---|---|
| Durable business queue | `deliveries` table status | What work exists? | PostgreSQL is authoritative state |
| Durable transport queue | Kafka requested topic | Which workers should wake up? | Kafka is replayable transport |
| Local execution queue | bounded worker executor queue | How much work can this process run? | concurrency needs backpressure |

The transactional outbox connects PostgreSQL to Kafka. This is the main queue
lesson: first make work durable in the database, then publish a transport signal
that can be duplicated safely.

The product behavior to demonstrate is simple: after `POST /events` returns, a
process restart or Kafka outage must not erase accepted delivery work.

## Kafka

Kafka records should be small prompts, not business truth. A
`relayhub.delivery.requested.v1` record tells a worker to inspect one delivery
row. The worker still asks PostgreSQL whether that delivery is pending,
terminal, retry-waiting, or already owned.

The important offset lesson is that Kafka commits are partition-local and
contiguous. With concurrent workers, offset `n + 1` may finish before offset
`n`, but the consumer must not commit past `n` until `n` has a durable
disposition.

## Async And Concurrency

Async means the API returns after durable acceptance, not after delivery. The
worker path runs later.

Concurrency means multiple deliveries can be in progress at the same time. The
main risk is not thread creation itself; the risk is allowing more work into
memory than the process can track or recover.

The simplified product teaches concurrency through:

- fixed worker thread count;
- bounded handoff queue;
- explicit worker lease;
- token/version fencing;
- manual Kafka commits after durable disposition;
- consumer pause when local capacity is exhausted.

The product behavior to demonstrate is saturation: when the receiver is slow and
the worker queue fills, the consumer pauses instead of accepting unbounded work.

## Retries

A retry is a persisted decision to try later. It is not a loop around HTTP and it
is not a sleeping worker thread.

The retry mechanic has four parts:

1. classify the outcome;
2. calculate a bounded next attempt time;
3. store that time with the delivery;
4. let a scheduler re-enqueue due work through the outbox.

This makes retries survive restart and lets the system expose retry backlog as a
real queue.

The first classifier retries connection failures, timeouts, `429`, and `503`.
Timeout is explicitly ambiguous because the receiver may have completed the
request even though RelayHub did not receive a response. Other non-success HTTP
statuses are permanent. Three total attempts and capped, jittered exponential
backoff are configurable defaults rather than hard-coded transport behavior.

The product behavior to demonstrate is a receiver outage: transient failure
moves the delivery to `RETRY_WAITING`, then later returns it to `PENDING`
without tying up a worker thread.

## Dead-Letter Queue

The DLQ is where work goes when normal processing should stop.

RelayHub has two DLQ sources:

- a delivery that exhausted retry attempts or failed permanently;
- a Kafka record that is malformed or semantically invalid.

The dead letter is not only a Kafka topic. It is also a PostgreSQL record, so a
test or operator can ask what failed and why even if Kafka publication is
delayed.

The product behavior to demonstrate is investigation: a permanently failed
delivery should have a terminal state, attempt history, and a dead-letter record
with safe diagnostic fields.

Malformed transport records use topic-partition-offset as their idempotency
identity. RelayHub commits their source offset only after the invalid
disposition, dead letter, and DLQ outbox obligation are durable.

## Recovery And Duplicate Handling

At-least-once delivery means a receiver can see duplicates. RelayHub controls
that risk; it does not pretend to eliminate it.

The main ambiguous case is HTTP success followed by a crash before result
persistence. The receiver may have acted, while RelayHub cannot prove the
outcome. The recovery path marks the old attempt `ABANDONED` and may retry. The
stable receiver idempotency key is what lets the receiver collapse duplicates.

The product behavior to demonstrate is a crash drill: stale worker completion
after lease recovery must update zero rows, and the delivery history must show
why another attempt was allowed.

## Autoscaling

Autoscaling is a response to sustained mismatch between arrival rate and
processing capacity.

For learning, start by changing worker thread count locally and observing:

- Kafka lag;
- oldest pending delivery age;
- in-flight deliveries;
- local queue depth;
- worker saturation;
- average and p95 attempt duration;
- retry backlog and DLQ count.

A useful first approximation is:

```text
max steady throughput ~= worker_count / average_attempt_duration
```

That formula is only a starting point. The real limit can become PostgreSQL
connections, Kafka partitions, receiver latency, HTTP connection pools, CPU, or
egress. The reason to measure several signals is to identify which limit is
active.

Later horizontal scaling can run more identical app replicas, but that is a
deployment decision. The first lesson is signal quality. Kafka lag tells you
records are not consumed yet; it does not fully describe work that has been
claimed, queued locally, running, retry-waiting, or blocked by a receiver.

The S5 load demonstration calibrates against measured mean attempt duration,
then submits work below, near, and above the estimated local capacity. A
sustained increase in oldest pending age while worker saturation remains high
is the primary evidence of insufficient delivery capacity. Kafka
consumer-position lag corroborates a transport backlog, but it is not a safe
horizontal-scaling trigger by itself.

The demonstration waits for warm-up deliveries to reach durable success before
reading the attempt timer. It asserts bounded pending-age growth below and near
capacity, then requires above-capacity arrival rate, PostgreSQL backlog,
increasing pending age, and local saturation. This prevents a stale zero-valued
gauge or a merely eventual drain from being mistaken for capacity evidence.

## Core Failure Scenarios

| Scenario | Expected behavior |
|---|---|
| API crashes after commit | delivery remains in PostgreSQL and outbox publisher can publish later |
| Outbox publisher crashes after Kafka acknowledgement | duplicate Kafka record is possible; loss is not |
| Worker crashes after claim | lease expires and work becomes recoverable |
| HTTP succeeds but persistence fails | receiver may see duplicate attempt later |
| Retryable receiver outage | retry time is persisted and work is re-enqueued later |
| Permanent failure | delivery becomes terminal and does not retry |
| Retry exhaustion | delivery is dead-lettered |
| Poison Kafka record | invalid disposition is stored and source offset can advance |
| Slow receiver | local queue fills, consumer pauses, and backlog metrics rise |
