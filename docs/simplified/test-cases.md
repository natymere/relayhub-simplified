# Automated test case guide

## Purpose

Every JUnit test method carries an inline comment that states what the test
proves and why the protected behavior matters. This guide provides a compact
index from each test case to the assurance concern it covers. The inline comment
is authoritative when implementation details change.

## Configuration and lifecycle

| Test case | Assurance purpose |
|---|---|
| `RelayHubPropertiesTest.validConfigurationIsAccepted` | A coherent bounded configuration can start. |
| `RelayHubPropertiesTest.rejectsNonPositiveBoundsWithPropertyName` | Invalid numeric bounds fail fast with an actionable property name. |
| `RelayHubPropertiesTest.rejectsDeliveryLeaseShorterThanHttpBoundary` | A lease cannot expire while its HTTP attempt may still be active. |
| `RelayHubPropertiesTest.rejectsOutboxLeaseShorterThanBrokerSendBoundary` | Outbox ownership outlives the bounded broker acknowledgement wait. |
| `RelayHubPropertiesTest.rejectsKafkaPollBatchLargerThanLocalCapacity` | A poll cannot create more work than local bounded capacity can track. |
| `RelayHubPropertiesTest.rejectsRetryMaximumBelowBaseDelay` | Retry delay bounds remain coherent. |
| `GracefulShutdownIntegrationTest.shutdownRejectsNewHandoffsAndDrainsAnActiveWorkerWithinTheBound` | Shutdown stops new handoffs and drains work that can finish safely. |
| `GracefulShutdownIntegrationTest.shutdownTimeoutInterruptsLocalExecutionInsteadOfWaitingForever` | A slow task cannot block termination indefinitely. |
| `GracefulShutdownIntegrationTest.shutdownTimeoutLeavesClaimedAttemptForDurableLeaseRecovery` | Interrupted claimed work remains durable, becomes `ABANDONED`, and is requeued with stable identity. |

## Intake, schema, and repository invariants

| Test case | Assurance purpose |
|---|---|
| `EventIntakeApiTest.eventSubmissionCreatesDurableDeliveryAndOutboxAndHonorsIdempotency` | Acceptance, snapshots, outbox state, replay, and conflict semantics are atomic and observable. |
| `EventIntakeApiTest.destinationRegistrationRejectsArbitraryUrls` | The simplified product does not bypass deferred SSRF controls. |
| `EventIntakeDurabilityTest.acceptedWorkSurvivesApplicationContextRestart` | API-accepted work is durable across process restart. |
| `MigrationUpgradeTest.populatedV1DatabaseUpgradesToV3WithoutLosingDeliveryState` | Operational schema upgrades preserve existing obligations. |
| `RepositoryInvariantTest.cleanDatabaseMigrates` | A clean PostgreSQL database receives the required schema. |
| `RepositoryInvariantTest.retryStateAndSingleRunningAttemptAreConstrained` | Retry state and active-attempt ownership cannot become contradictory. |
| `RepositoryInvariantTest.deliveryStatusAndAttemptNumberingAreConstrained` | Status values and immutable attempt ordering remain valid. |
| `RepositoryInvariantTest.deliveryLeaseCompletionIsFencedByTokenAndVersion` | Only the current lease owner can complete a delivery. |
| `RepositoryInvariantTest.staleAttemptCompletionUpdatesZeroRows` | Late stale-worker results are harmless. |
| `RepositoryInvariantTest.outboxLogicalDedupeKeyIsUnique` | One logical publication produces at most one outbox obligation. |
| `RepositoryInvariantTest.outboxCrashAfterBrokerAckLeavesRepublishableObligation` | Broker acknowledgement followed by a crash may duplicate but cannot lose publication. |

## Delivery, retry, recovery, and DLQ

| Test case | Assurance purpose |
|---|---|
| `DeliveryWorkerTest.missingDeliveryDoesNotAuthorizeKafkaOffsetCommit` | Missing authoritative state cannot be acknowledged as processed. |
| `DeliveryFailureTransitionTest.retryableCompletionPersistsRetryTimeAndClearsLeaseAtomically` | Retry scheduling and attempt completion commit together. |
| `DeliveryFailureTransitionTest.permanentCompletionCreatesOneDeadLetterAndOneLogicalOutboxMessage` | Permanent failure creates singular terminal and publication evidence. |
| `DeliveryLeaseRecoveryIntegrationTest.expiredAttemptIsAbandonedAndImmediatelyReenqueuedWithStableSnapshot` | Crash recovery preserves ambiguity, snapshot identity, and stale-worker fencing. |
| `DeliveryLeaseRecoveryIntegrationTest.expiredFinalAttemptIsDeadLetteredAndNonExpiredAttemptIsUntouched` | Recovery respects retry exhaustion and valid leases. |
| `FailureClassifierTest.classifiesOnlyNamedHttpStatusesAsRetryable` | Only the documented HTTP statuses retry. |
| `FailureClassifierTest.classifiesConnectionAndTimeoutFailuresAsRetryable` | Connection and ambiguous timeout failures remain distinguishable. |
| `FailureClassifierTest.treatsUnexpectedClientFailureAsPermanent` | Client defects do not enter futile retry loops. |
| `RetryBackoffTest.appliesExponentialDelayAndEqualJitter` | Backoff grows predictably and spreads retry traffic. |
| `RetryBackoffTest.capsDelayBeforeApplyingJitter` | Retry delay remains bounded at high attempt numbers. |
| `RetrySchedulerIntegrationTest.enqueuesOnlyDueRetriesAndCreatesOneLogicalNextAttemptMessage` | Due-time scanning is correct and idempotent. |
| `DeadLetterRepositoryTest.invalidKafkaDispositionAndDlqOutboxAreIdempotentAndSafe` | Poison records produce singular safe diagnostic evidence. |
| `DeadLetterRepositoryTest.invalidSourceCoordinatesAndDeadLetterSourceShapeAreConstrained` | Dead-letter provenance cannot be malformed or ambiguous. |
| `OutboxLeaseRecoveryTest.expiredLeaseIsReclaimedAndStalePublisherCannotMutateIt` | Crashed publisher leases recover without stale-owner mutation. |

## Kafka delivery and concurrency

| Test case | Assurance purpose |
|---|---|
| `KafkaFirstDeliveryIntegrationTest.submittedEventIsPublishedConsumedAndDeliveredOnce` | The complete outbox-to-Kafka-to-HTTP product path works with durable attempt evidence. |
| `ContiguousOffsetTrackerTest.laterCompletionCannotCommitPastEarlierUnfinishedOffset` | Out-of-order workers cannot skip unfinished partition work. |
| `ContiguousOffsetTrackerTest.cancelledOffsetBlocksCommitUntilItIsSubmittedAndCompletedAgain` | A rejected handoff remains uncommitted until genuinely processed. |
| `KafkaBoundedConcurrencyIntegrationTest.boundedWorkerPoolPausesKafkaAndStillDeliversAllWork` | Backpressure bounds memory while retaining eventual delivery. |
| `KafkaBoundedConcurrencyIntegrationTest.laterFinishedOffsetDoesNotCommitPastEarlierRunningOffset` | Real concurrent completion preserves contiguous commits. |
| `InvalidKafkaMessageIntegrationTest.malformedRecordIsPersistedAndDoesNotBlockFollowingValidWork` | Poison transport input is durable and does not block the partition. |
| `KafkaReliabilityIntegrationTest.transientFailureWaitsDurablyAndThenSucceeds` | Transient failure retries from persisted time without sleeping a worker. |
| `KafkaReliabilityIntegrationTest.permanentAndExhaustedFailuresCreateSingleDlqEvidence` | Permanent and exhausted paths stop with one dead-letter record. |
| `KafkaReliabilityIntegrationTest.timeoutRemainsAmbiguousAndEveryAttemptUsesTheStableReceiverKey` | Ambiguous timeout retries expose one stable receiver idempotency key. |

## Operations and observability

| Test case | Assurance purpose |
|---|---|
| `HealthReadinessIntegrationTest.livenessAndReadinessAreUpWhenQueueIsDisabledAndDatabaseIsAvailable` | Liveness stays process-focused while readiness includes required dependencies. |
| `HealthReadinessIntegrationTest.unavailableKafkaMakesItsReadinessContributionDownWithoutCredentials` | Queue-enabled readiness fails safely when Kafka is unavailable. |
| `OperationalMetricsIntegrationTest.databaseBacklogGaugesReflectAuthoritativeState` | Backlog telemetry derives from PostgreSQL business truth. |
| `OperationalMetricsIntegrationTest.processMetricsUseOnlyBoundedOutcomeTags` | Attempt and retry telemetry remains low-cardinality. |
| `StructuredLoggingIntegrationTest.intakeLogContainsSafeStructuredIdentifiersButNotRequestSecrets` | Structured diagnostics exclude payloads, secrets, and idempotency keys. |

