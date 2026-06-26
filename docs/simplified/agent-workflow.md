# Simplified agent workflow

## Purpose

Use this workflow when a prompt explicitly names the simplified track or files
under `docs/simplified/`. The goal is to keep Codex work focused on one
product slice at a time without reintroducing the multi-service architecture.

The simplified track still requires rigorous evidence. The difference is scope:
agents should build vertical slices of the modular monolith rather than separate
deployable roles or broad infrastructure.

## Read First

For simplified-track work, read:

- `AGENTS.md`;
- `docs/simplified/README.md`;
- `docs/simplified/architecture.md`;
- `docs/simplified/milestones.md`;
- `docs/simplified/gates.md`;
- `docs/simplified/decisions.md`;
- `docs/simplified/learning-map.md`;
- specific source files and tests named by the work package.

Read the root production-shaped docs only when the work package explicitly asks
for comparison or when a repository-level rule appears to conflict with the
simplified track. A lower-precedence simplified document must not weaken
non-negotiable safety rules such as at-least-once honesty, transactional outbox
publication, bounded executors, and no HTTP inside database transactions.

## Work Package Template

Use this template for implementation:

```text
Complete simplified Milestone <S#>, work package <name>, and no later milestone work.

Read first:
- AGENTS.md
- docs/simplified/README.md
- docs/simplified/architecture.md
- docs/simplified/milestones.md
- docs/simplified/gates.md
- docs/simplified/decisions.md
- docs/simplified/learning-map.md
- <specific existing source files and tests>

Goal:
<one observable product behavior>

In scope:
- <specific package, migration, endpoint, worker, scheduler, or test behavior>

Non-goals:
- <later simplified milestone features>
- <deferred production concerns that must not be added>

Required gates:
- <Project Shape, Queue, Attempt Evidence, Retry, DLQ, Concurrency, Autoscaling Signal, Product Readiness, or Failure Honesty>

Done when:
- <testable acceptance criterion 1>
- <testable acceptance criterion 2>
- <demo command or focused verification command and expected result>

Execution protocol:
1. Inspect the listed files and existing tests before editing.
2. State any conflict with the simplified architecture or repository rules before changing the design.
3. Implement only the scoped product slice and tests.
4. Run the specified verification commands and inspect the resulting diff.
5. Update simplified docs only when the implementation changes a documented mechanic or gate.
6. Stop after this work package. Do not begin the next milestone.

Final report:
- files changed and why;
- tests/commands run and results;
- product behavior demonstrated;
- gate evidence;
- deferred work and blockers.
```

## Milestone Gate Review Prompt

Use a separate review pass before activating the next simplified milestone:

```text
Review the current repository against simplified Milestone <S#> in docs/simplified/milestones.md. Do not implement new features.

Check every applicable simplified gate against code, migrations, tests, demos, and documentation. Identify missing product behavior, reliability invariant violations, unbounded concurrency, untested crash boundaries, module sprawl, or documentation mismatch. Classify findings as blocker, required before next milestone, or deferred by the simplified plan.
```

## Thread Discipline

Use one focused thread per simplified milestone or tightly bounded work package.
Do not start separate threads for tiny sub-mechanics unless they can edit
different files and still converge cleanly.

Prefer this prompt shape: **goal, context, constraints, done when**. It gives an
agent an observable product target and prevents a broad architecture document
from becoming permission to build every listed technology.
