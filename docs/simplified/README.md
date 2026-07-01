# RelayHub simplified learning track

## Purpose

This folder defines a smaller RelayHub path for learning distributed job queue
mechanics without turning the project into a multi-service platform first.

The learning target is still realistic: accepted work is durable, Kafka is used as
transport, retries are persisted, dead letters are explicit, and concurrency is
bounded. The simplification is about project shape and milestone order, not about
pretending that distributed failure modes do not exist.

Use this track when the goal is to understand:

- queues;
- dead-letter queues;
- retries;
- autoscaling signals;
- async execution and concurrency.

Read these files as a set:

- `architecture.md` describes the simplified product shape.
- `milestones.md` defines the six milestone gates.
- `gates.md` is the simplified assurance checklist for each milestone.
- `decisions.md` records the few design choices that protect core failure
  behavior.
- `learning-map.md` maps each concept to product behavior and failure modes.
- `test-cases.md` indexes every automated test and the assurance concern it
  protects.
- `agent-workflow.md` defines how to scope Codex work packages for this track.

## Scope

Start with one Spring Boot application and one Maven module. A second module is
allowed only if it creates a clean `core` and `app` boundary without reintroducing
dependency sprawl.

The application contains separate packages and named executors for the API,
outbox publisher, Kafka consumer, worker pool, retry scheduler, lease reaper, and
mock receiver. These are roles inside one process, not separate deployable JVMs.

PostgreSQL remains the authoritative business state. Kafka remains replayable
transport. The transactional outbox remains the only database-to-Kafka publication
path.

The simplified product must still be operable: it should accept events, deliver
to configured mock destinations, expose status and attempt history, retry
transient failures, dead-letter exhausted work, recover expired leases, and show
capacity signals.

## What Stays

- Java 21 and Spring Boot.
- PostgreSQL, Flyway SQL migrations, and explicit SQL repositories.
- Kafka topics for requested work and dead-lettered work.
- Transactional outbox for work publication.
- A bounded worker executor and bounded in-memory handoff.
- Persisted retries with capped backoff and no long worker-thread sleeps.
- At-least-once delivery semantics with stable receiver-visible identifiers.
- A local mock receiver for controlled success, transient failure, timeout, and
  permanent failure cases.

## What Is Stripped Away Initially

- Separate API, dispatcher, worker, scheduler, and receiver Spring Boot services.
- Broad `apps/` and `libs/` module splitting.
- Kubernetes manifests, pod disruption budgets, and HPA configuration.
- Full production SSRF controls.
- Full tenant authorization and secret-provider plumbing.
- Replay APIs and immutable multi-run audit depth beyond what retries need.
- Tracing infrastructure, dashboard polish, and production alerting.
- Resilience4j policies unless a later measurement shows a concrete need.

## Non-Negotiable Learning Rules

1. Do not claim exactly-once external delivery.
2. Do not use Kafka as business truth.
3. Do not publish Kafka messages directly from business code; use the outbox.
4. Do not hold a database transaction open during Kafka publication or HTTP.
5. Do not use unbounded worker queues or unbounded executors.
6. Do not implement retries by sleeping worker threads.
7. Do not add hidden HTTP retries; one platform attempt makes one HTTP call.
8. Do not add another module, service, queue, or abstraction unless a milestone
   names the reason.

## How This Relates To The Existing Docs

The existing root docs describe a production-shaped platform. This folder is a
candidate simplified track. It keeps the core reliability lessons but changes the
project shape to a modular monolith.

Until the repository-level instructions are updated, this folder does not silently
weaken higher-precedence rules. Treat it as the proposed plan for the simplified
direction and use it explicitly in future work-package prompts.

## Milestone Count

Six milestones are enough for the simplified track:

1. define the simplified product contract;
2. accept work durably;
3. deliver the first webhook through Kafka and the outbox;
4. add bounded concurrency and offset safety;
5. add retries, DLQ, and recovery;
6. harden the local product and prove capacity behavior.

More milestones should be work-package splits inside those stages, not new
architectural phases.
