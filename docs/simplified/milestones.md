# Simplified milestone plan

## Operating Rule

Only one simplified milestone is active at a time. A milestone is complete only
when it delivers a working product slice, focused tests, a repeatable demo
command, and a short learning note. Compilation alone is not a gate.

The simplified track is complete through **S5 - Product Readiness And Capacity
Evidence**. S5 passed its Java 21 verification, executable demos, capacity
demonstration, and gate review on 2026-07-01. No later milestone is active.

This track uses six milestones, including the documentation reset. The point of
simplification is not to remove reliability; it is to avoid stretching one
learning objective across too many artificial phases. If a milestone feels large,
split it into work packages, not new architecture milestones.

## S0 - Simplified Product Contract

Create and review the simplified documentation track. Define the modular
monolith shape, product boundary, milestone order, learning goals, gates, and
agent workflow.

**Gate:** the simplified docs explain how RelayHub remains a reasonable working
product while focusing on queues, retries, DLQ, async/concurrency, and
autoscaling signals. The docs also name which production concerns are deferred
and why they are not required for the first learning product.

## S1 - Foundation And Durable Intake

Flatten toward one Spring Boot app module, or at most `core` plus `app`.
Introduce the lean Flyway schema, configured mock destinations, event submission,
request idempotency, delivery snapshot fields, and initial outbox writes.

The product can accept work after this milestone, but it does not need to deliver
webhooks yet.

**Gate:** a clean database migrates; repository tests prove delivery status
constraints, attempt numbering, active lease fencing, and outbox uniqueness; an
API test proves that accepted work survives restart because the event, delivery,
snapshot fields, and outbox row commit together; duplicate idempotency key plus
same request returns the same result; same key plus different request returns
`409 Conflict`.

## S2 - Kafka Queue And First Delivery

Implement the outbox publisher, `relayhub.delivery.requested.v1` topic, Kafka
consumer, sequential worker path, centralized HTTP client, mock receiver, and
basic delivery status API.

This is the first end-to-end product milestone: an accepted event is delivered
asynchronously to a configured mock destination.

**Gate:** a submitted event reaches the mock receiver; one platform attempt
makes one HTTP call; the worker creates an attempt record before HTTP and
completes it afterward; HTTP never runs inside a database transaction; Kafka
offset commit happens only after a durable claim or terminal outcome; a crash
after broker acknowledgement can duplicate a Kafka record but cannot lose the
outbox obligation.

## S3 - Bounded Concurrency And Backpressure

Introduce a fixed delivery worker pool, bounded handoff queue, capacity-aware
Kafka pause/resume, and contiguous offset tracking per partition. Keep the app
as one deployable; concurrency is expressed through named executors and measured
capacity, not through premature service splitting.

**Gate:** later offset completion cannot commit past an earlier unfinished
offset; queue saturation pauses intake instead of creating untracked work;
delivery claims use token/version fencing; stale worker completion updates zero
rows; metrics expose worker threads, queue depth, in-flight deliveries,
rejections, and paused partitions.

## S4 - Retries, DLQ, And Recovery

Add failure classification, persisted retry scheduling, due-retry re-enqueue,
dead-letter records, `relayhub.delivery.deadlettered.v1`, invalid Kafka message
disposition, delivery lease recovery, and outbox lease recovery.

This milestone teaches the main failure boundaries as one coherent reliability
slice: retryable work waits durably, exhausted work becomes inspectable, poison
transport input does not block the queue forever, and crashed workers leave
recoverable state.

**Gate:** timeout, connection failure, `429`, and `503` retry when attempts
remain; permanent `400` does not retry; retry timing is persisted and no worker
thread sleeps for retry time; exhausted delivery creates one dead-letter row and
one logical DLQ outbox message; malformed Kafka records produce one durable
invalid-message disposition and one logical DLQ event; expired in-progress work
becomes retryable or dead-lettered according to attempt count; duplicate
external delivery after ambiguous failure is documented and controlled by the
receiver idempotency key.

## S5 - Product Readiness And Capacity Evidence

Harden the modular monolith into a usable local product. Add Docker Compose,
configuration bounds, health/readiness checks, graceful shutdown, structured
logs, low-cardinality metrics, local scripts, and capacity demonstrations.

Autoscaling is taught here as a measurement problem before Kubernetes is added.
Use configurable worker counts and load scripts to show the relationship between
arrival rate, service time, worker count, Kafka lag, oldest pending age, retry
backlog, local queue depth, and saturation.

**Gate:** every core concept has an executable demo and an automated test or
test-supported scenario; a local load script demonstrates under-capacity, stable
capacity, and over-capacity behavior; docs explain which signal would drive
horizontal scaling later and why Kafka lag alone is incomplete; graceful shutdown
leaves unfinished work recoverable; normal logs and metrics do not expose
secrets, signatures, authorization headers, or full payloads.
