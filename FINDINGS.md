# Findings

## Results

| Result | Value | Evidence |
|---|---:|---|
| BUILD, synthetic matcher day-one oracle | 29/29 rows | `K1Day1OracleTest.allDay1RowsMatchTheOracle` |
| BUILD, synthetic transition table | 104/104 rows | `TransitionTableTest.matchesTransitionOracle` |
| BUILD, synthetic episode oracle | 18/18 rows across four snapshots | `EpisodeOracleTest.matchesFixtureSnapshot` |
| BUILD, synthetic evaluation | Seeds 42, 7, and 1234, with 12,921 labelled rows per seed; recall, precision, and reason-code accuracy 1.000000; 0 field mismatches | `SimulatorEvaluationTest.t6EvaluatesSeedsAgainstIndependentGroundTruth` |
| BUILD, synthetic full verification | core 153, simulator 8, service 56; 217 total, 0 failed, 0 errors, 0 skipped | Final `mvnw -B verify` report |
| BUILD, synthetic matcher scaling, 20,000 generated records per run | Positions, movements and trades: from 29–47 s to under 1 s each after indexing every pass by bucket; results identical | One-off before/after check on a single workstation: one timed run per type, and one result hash over 1,600 seeded random inputs. Not a benchmark suite and not part of the build |

The BUILD, synthetic 100% results are expected by construction, because the simulator injects the break types the matcher defines. This checks implementation against generated truth, not real-world accuracy.

## Definition-of-done evidence

| Requirement | Test class and method | Result |
|---|---|---|
| Full Maven verification with PostgreSQL and Kafka Testcontainers | Maven `verify` | Pass, 217 tests, 0 skipped |
| Matcher fixture oracle | `K1Day1OracleTest.allDay1RowsMatchTheOracle` | Pass, 29/29 |
| Episode fixture oracle | `EpisodeOracleTest.matchesFixtureSnapshot` | Pass, 18/18 |
| Sign-off transition fixture oracle | `TransitionTableTest.matchesTransitionOracle` | Pass, 104/104 |
| End-to-end simulator feeds produce runs and breaks equal to generated truth | `CloseLifecycleE2ETest.simulatorFeedRunsThroughCloseLifecycleAuditAndOutbox` | Pass |
| Missing batch becomes incomplete and does not resolve prior breaks | `CloseLifecycleE2ETest.simulatorFeedRunsThroughCloseLifecycleAuditAndOutbox` | Pass |
| Incomplete correction blocks approval, then completion stales the old version and opens the next | `CloseLifecycleE2ETest.simulatorFeedRunsThroughCloseLifecycleAuditAndOutbox` | Pass |
| Approval against the stale version is refused | `CloseLifecycleE2ETest.simulatorFeedRunsThroughCloseLifecycleAuditAndOutbox` | Pass |
| Three distinct users lock the new version without a supersession of an unlocked version | `CloseLifecycleE2ETest.simulatorFeedRunsThroughCloseLifecycleAuditAndOutbox` | Pass |
| Late batch creates a post-close exception; reopen locks a new version and preserves the old locked row | `CloseLifecycleE2ETest.simulatorFeedRunsThroughCloseLifecycleAuditAndOutbox` | Pass |
| Audit chain verifies after lifecycle transitions | `CloseLifecycleE2ETest.simulatorFeedRunsThroughCloseLifecycleAuditAndOutbox` | Pass |
| Redelivery creates no duplicate staging or trigger | `IngestIntegrationTest.happyPathManifestBeforeRecordsAndRedeliveryAreIdempotent` | Pass |
| Same message ID with changed payload or identity is a blocking conflict | `IngestIntegrationTest.sameMessageIdPayloadAndEnvelopeIdentityDetermineDuplicateOrConflict` | Pass |
| Malformed message is routed to a dead-letter topic and the listener continues | `IngestIntegrationTest.invalidMessagesRouteToDltAndListenerContinues` | Pass |
| Manifest mismatch creates a blocking issue | `IngestIntegrationTest.extraRecordsAndEqualCountHashMismatchAreBlocking` | Pass |
| Currency mismatch diagnostic is produced | `K1Day1OracleTest.allDay1RowsMatchTheOracle` and the simulator evaluation | Pass |
| Corrections apply to the chain tip and forks raise a conflict | `S3IntegrationTest.activeSetFollowsReplacementCancelAddAndExcludesFork` and `IngestIntegrationTest.orphanClearsAndForkOrCrossTypeReplacementRaisesCorrectionConflict` | Pass |
| A sequence gap blocks completeness until the missing correction arrives | `IngestIntegrationTest.gapClearsAndNewCompleteDigestTriggerAppearsWhenMissingCorrectionArrives` | Pass |
| A changed FX snapshot changes the run ID for the same messages | `S3IntegrationTest.changedFxSnapshotChangesRunIdForSameMessages` | Pass |
| A changed security cross-reference snapshot changes the run ID for the same messages | No dedicated test found | No automated test |
| Concurrent approval produces one winner | `C7DeadlockRegressionTest.c1ConcurrentApprovalsHaveOneWinnerAcrossTwentyClosings` | Pass |
| HTTP contract on transitions: missing ETag 400, stale ETag 412, wrong role 403, system-only action 403, with no state change | `S3IntegrationTest.transitionHttpContractRejectsMissingStaleWrongRoleAndSystemAction` | Pass |
| Compose builds and starts the services; the simulator publishes BASE feeds | Manual Compose run | Pass, no automated test |
| OpenAPI and CSV report routes load | `S3IntegrationTest.breakAgeingCloseEtagCsvAndOpenApiReadPathsWork` and manual Compose run | Pass |

## What testing changed

- A lock per fund and date allowed a late record for one date to affect another date's close. The service now takes one advisory lock per fund. BUILD, synthetic, the cross-date concurrency tests `c8ApproveAndLateFeedSerializeAcrossDatesInBothOrders`, `c9ConcurrentLateRecordsForLockedDatesShareAuditChainSafely`, and `c10ConcurrentEpisodeRebuildsForTwoDatesConverge` fail when that fund lock is switched off.
- Open exceptions were checked at PREPARE but could remain open through APPROVE. The approval guard rechecks assigned open exceptions. Proof: `h1ApproveExceptionGuardRunsAfterTransitionRoleAndStateChecks`.
- Transaction start time did not reliably order runs that completed out of order. `run_seq` is assigned under the fund lock and drives latest-run and episode selection. Proof: `c11LatestCompleteRunUsesCommitSequenceAfterOlderTransactionFinishesLast`.
- The matcher passes rescanned full lists, so time grew about fourfold when records doubled. Each pass now looks records up by bucket. Proof: identical result hash before and after, plus the day-one oracle and simulator evaluation.
- Outbox rows could be selected in an order different from state changes. The publisher claims rows by sequence under one publisher lock. Proof: `f1ApproveAndLockEventsPreserveTheirWriteOrderTwentyTimes` and `c6TwoPublisherInstancesPreservePerKeyOrderAndPublishEveryEventOnce`.

## Limits

The implementation does not cover real custodian formats such as SWIFT or ISO 20022, corporate actions, FX conversion of breaks, schema registry, OAuth 2.0, NAV, or load testing. USD is used for materiality only. Greedy matching is not globally optimal. Matching cost is quadratic within a bucket, so a single very large bucket would be slow. Data is synthetic only. Kafka is a single broker in Compose and Testcontainers. Compose keeps PostgreSQL data only for the life of its container, and the service creates its schema at startup, so restart the service if the database container is recreated. The service processes one fund serially, while separate funds may proceed concurrently. The reports and API do not provide an operator UI.

## Deferred

No scope cuts were made in this release. Possible next steps are minimum-cost assignment, OAuth 2.0, and a user interface.
