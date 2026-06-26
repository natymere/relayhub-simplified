# RelayHub agent instructions

## Mission

Build RelayHub, a production-shaped platform that accepts business events and delivers webhooks asynchronously. It uses Java 21, Spring Boot, PostgreSQL, Flyway SQL migrations, JDBI, Kafka, `RestClient`, Resilience4j where justified, Micrometer, Docker Compose, and Kubernetes later.

RelayHub provides at-least-once webhook delivery. Duplicate external delivery is possible and must be controlled through stable receiver-visible identifiers and idempotent internal state transitions. Do not claim exactly-once external delivery.

## Read before changing code

1. Read `docs/milestones.md` and identify the active milestone.
2. Read `docs/architecture.md` for schema, ownership, API, Kafka, and snapshot decisions.
3. Read `docs/reliability.md` for every change affecting workers, retries, Kafka, outbox, HTTP, or state transitions.
4. Read `docs/operations.md` for security, observability, capacity, and deployment work.
5. Read `docs/assurance-matrix.md` when planning or reviewing a milestone.
6. Read `docs/agent-workflow.md` before accepting or delegating a milestone work package.

Implement only the active milestone. Later capabilities are deferred, not implicitly authorized.

## Non-negotiable correctness rules

- PostgreSQL is the authoritative business state.
- Kafka is replayable transport, not business truth.
- Every database-to-Kafka event is emitted through the transactional outbox, including initial dispatch, retry dispatch, dead-letter publication, and invalid-message disposition.
- Kafka offsets are committed only after a terminal state, persisted ignored/invalid disposition, or durably recoverable lease. Commits are contiguous within each partition.
- At most one valid worker lease may update a delivery run at a time. Lease tokens and versions fence stale workers.
- HTTP calls occur outside database transactions. Never hold a DB transaction open for Kafka publication or outbound HTTP.
- Every retry and replay is persisted, bounded, observable, and idempotent. Do not use long worker-thread sleeps.
- Duplicate external delivery is possible and documented. Do not claim exactly-once external delivery.
- Use bounded queues, bounded executors, and visible saturation metrics. Never use an unbounded queue or executor.
- Snapshot destination URL, secret reference/version, payload representation, and signing version for a delivery job. Do not silently apply edited destination configuration to a retry.
- The same tenant idempotency key with a different canonical request hash is `409 Conflict`.
- A replay creates a new delivery run and keeps original run and attempt history immutable.
- Never log secrets, authorization headers, signatures, or complete webhook payloads by default.
- Do not accept arbitrary external destination URLs until the SSRF requirements in `docs/operations.md` are implemented. Early milestones use configured mock destinations only.

## Specification ownership

`AGENTS.md` defines mandatory repository rules. Accepted ADRs resolve detailed design choices. Architecture, reliability, and operations documents describe the accepted design; milestones define delivery order and gates; a work-package prompt defines scope only. A lower-precedence document must not weaken a higher-precedence rule.

Changing a correctness rule requires an ADR update, corresponding specification update, and an added or amended verification test in the same work package.

## Engineering rules

- Use SQL Flyway migrations. Do not use Hibernate schema generation.
- Prefer explicit JDBI SQL and domain-specific compare-and-set repository methods to generic entity updates.
- Keep controllers thin, transactions in application services, and repositories SQL-focused.
- Centralize dynamic webhook HTTP behavior behind one typed abstraction. `@HttpExchange` is for fixed-base-URL integrations; dynamic webhook delivery uses the centralized `RestClient` client.
- One platform delivery attempt makes one HTTP call. Do not add hidden HTTP retries.
- Use Java records for immutable contracts and named thread factories for executors.
- Add comments when offset commits, leases, concurrency, retries, or idempotency are non-obvious.

## Milestone workflow

For each work package, state the goal, relevant files, constraints, non-goals, acceptance criteria, and verification command before editing. Inspect existing code and tests first. If the requested work conflicts with the specification, stop and report the conflict rather than silently changing the architecture.

Before declaring work complete:

1. Add or update the smallest relevant tests.
2. Run the relevant checks and report the exact commands and results.
3. Inspect the diff for scope creep and missed constraints.
4. Update the affected specification or ADR when a documented decision changes.
5. Report files changed, evidence for each acceptance criterion, and deferred work.

Do not start the next milestone until the current milestone's gate in `docs/milestones.md` is satisfied.

## Repository layout

```text
apps/     deployable API, dispatcher, worker, scheduler, and mock receiver
libs/     domain, database, Kafka, HTTP, observability, and test support
docs/     architecture, reliability, operations, assurance matrix, milestones, ADRs, agent workflow
deploy/   Docker and Kubernetes resources, introduced only by their milestone
scripts/  repeatable demonstrations and verification helpers
```

When commands do not yet exist, discover the current build tool rather than inventing a command. Add a repeatable command only when its milestone requires it, then document it in the relevant README or milestone evidence.
