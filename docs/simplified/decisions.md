# Simplified decision log

## Purpose

This file records only the decisions that protect the simplified product's core
failure behavior. It is intentionally lighter than a full ADR set.

Each entry should stay short: decision, consequence, and what would require
revisiting it.

## D1 - Modular Monolith First

**Decision:** Build one Spring Boot application, or at most `core` plus `app`,
with runtime roles separated by packages and named executors.

**Consequence:** Queue mechanics remain visible in one codebase, while worker
concurrency, scheduling, and publishing still have explicit ownership.

**Revisit if:** local role boundaries become harder to test than separate
runtime roles, or a later deployment milestone requires independent scaling.

## D2 - PostgreSQL Owns Business State

**Decision:** Kafka records are prompts to inspect PostgreSQL state, not the
source of delivery truth.

**Consequence:** Duplicate Kafka records are resolved by database state, and a
worker can decide safely whether a delivery is pending, terminal, retry-waiting,
or already leased.

**Revisit if:** the product intentionally changes to an event-sourced model with
a separate documented source of truth.

## D3 - Transactional Outbox Is Mandatory

**Decision:** Every database-to-Kafka publication starts as an outbox row
written in the same transaction as the state change.

**Consequence:** Kafka outage or process crash can delay or duplicate transport
signals, but accepted work is not silently lost.

**Revisit if:** the storage and broker are replaced by a single system that can
atomically persist state and transport messages.

## D4 - Attempt Evidence Before HTTP

**Decision:** A worker creates a `RUNNING` attempt row before starting the
outbound HTTP call.

**Consequence:** A crash after request transmission still leaves evidence that
the receiver may have seen an external side effect.

**Revisit if:** outbound delivery becomes a fully internal operation that can be
made atomic with the database update.

## D5 - Bounded Local Concurrency

**Decision:** Delivery execution uses fixed-size executors and bounded handoff
queues. Consumer intake pauses when local capacity is exhausted.

**Consequence:** Saturation is visible and controlled instead of becoming
unbounded memory growth or untracked in-process work.

**Revisit if:** backpressure moves to another explicit bounded mechanism with
equivalent metrics and recovery behavior.

## D6 - Persisted Retry Scheduling

**Decision:** Retry timing is stored in PostgreSQL and due retries are
re-enqueued through the outbox.

**Consequence:** Retries survive restart, do not occupy sleeping worker threads,
and can be measured as backlog.

The first policy uses three total attempts and configurable exponential backoff
with equal jitter. Connection failure, timeout, `429`, and `503` are retryable;
other HTTP failures are permanent. These defaults keep local demonstrations
short while preserving the durable scheduling mechanism.

**Revisit if:** a durable external scheduler replaces the database scheduler and
keeps the same state, idempotency, and observability guarantees.

## D7 - DLQ Has Database Evidence And Kafka Notification

**Decision:** Dead letters are stored in PostgreSQL and published to Kafka
through the outbox.

**Consequence:** Operators and tests can inspect terminal failures even when DLQ
publication is delayed, and poison Kafka records do not block a partition
forever.

Permanent delivery failures retain `FAILED_PERMANENT`; exhausted retries and
leases use `DEAD_LETTERED`. Both produce one database dead letter and one logical
DLQ outbox message.

**Revisit if:** a later product feature introduces a stronger incident or audit
store that replaces the local dead-letter table.

## D8 - External URLs Are Deferred

**Decision:** The simplified product accepts configured mock destinations only.

**Consequence:** Queue, retry, DLQ, and concurrency mechanics can be learned
without mixing in SSRF, DNS rebinding, secret rotation, and arbitrary egress
policy.

**Revisit if:** a milestone explicitly adds production destination validation
and the related security tests.
