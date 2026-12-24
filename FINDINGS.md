# Findings

## Results

| Result | Value | Evidence |
|---|---:|---|
| BUILD, synthetic matcher day-one oracle | 29/29 rows | `K1Day1OracleTest.allDay1RowsMatchTheOracle` |
| BUILD, synthetic transition table | 104/104 rows | `TransitionTableTest.matchesTransitionOracle` |
| BUILD, synthetic episode oracle | 18/18 rows across four snapshots | `EpisodeOracleTest.matchesFixtureSnapshot` |
| BUILD, synthetic evaluation | Seeds 42, 7, and 1234, with 12,921 labelled rows per seed; recall, precision, and reason-code accuracy 1.000000; 0 field mismatches | `SimulatorEvaluationTest.t6EvaluatesSeedsAgainstIndependentGroundTruth` |
| BUILD, synthetic full verification | core 262, simulator 14, service 85; 361 total, 0 failed, 0 errors, 0 skipped | Final `mvnw -B verify` report |
| BUILD, synthetic lot-relief oracle | 17 cases | `LotReliefOracleTest` |
| BUILD, synthetic tax-lot oracle | 20 case-dates | `TaxLotOracleTest` |
| BUILD, synthetic position-valuation oracle with bridges | 21 cases | `ValuationOracleTest` |
| BUILD, synthetic timing and overdue oracle | 3 cases over three days | `OverdueTimingOracleTest` |
| BUILD, synthetic two-book evaluation | Seeds 42 / 7 / 1234: 2,422 / 2,562 / 2,511 labelled rows, 0 differences; all data-quality results equal; every bridge adds up | `BookEvaluationTest.threeSeedsEqualTheLabelledTruth` |
| BUILD, synthetic evaluation failure cases | A changed amount, deleted row, and invented row are each reported | `BookEvaluationTest.theComparisonReportsChangedMissingAndInventedRows` |
| BUILD, synthetic matcher scaling, 20,000 generated records per run | Positions, movements and trades: from 29–47 s to under 1 s each after indexing every pass by bucket; results identical | One-off before/after check on a single workstation: one timed run per type, and one result hash over 1,600 seeded random inputs. Not a benchmark suite and not part of the build |

The BUILD, synthetic 100% results are expected by construction, because the simulator injects the break types the matcher defines. This checks implementation against generated truth, not real-world accuracy. Two-book cases are fixed and labelled in advance; the seed changes only the clean positions. Expected values were worked out from the rules, not taken from the service.

## Two-book results by day

The internal book (IBOR, trade date) is compared with the fund-accounting book (ABOR). The figures are BUILD results on synthetic data: seed 42, all three funds, about 200 positions, 39 labelled cases. `BookEvaluationTest` writes them to `runs/sim/books-42/metrics.csv`; the runs folder is not in the repository.

**Matching and ageing**

| Reconciliation | Measure | 23 Dec | 24 Dec | 28 Dec | 29 Dec |
|---|---|---:|---:|---:|---:|
| R4 position and valuation | Internal records compared | 198 | 198 | 199 | 199 |
|  | Matched | 193 | 188 | 189 | 191 |
|  | Matched automatically | 97.5 % | 94.9 % | 95.0 % | 96.0 % |
|  | Breaks | 6 | 12 | 13 | 10 |
|  | Age 0–1 / 2–5 business days | 6 / 0 | 12 / 0 | 11 / 2 | 6 / 4 |
| R5 tax lots | Internal records compared | 344 | 342 | 341 | 337 |
|  | Matched, exact / within tolerance / split lots | 335 / 1 / 5 | 329 / 1 / 5 | 326 / 1 / 5 | 323 / 1 / 5 |
|  | Matched automatically | 99.1 % | 98.0 % | 97.4 % | 97.6 % |
|  | Breaks | 9 | 16 | 22 | 18 |
|  | Age 0–1 / 2–5 business days | 9 / 0 | 16 / 0 | 17 / 5 | 11 / 7 |

**Breaks by reason and owner**

| Type | Reason | Owner | 23 Dec | 24 Dec | 28 Dec | 29 Dec |
|---|---|---|---:|---:|---:|---:|
| R4 | `ACCRUAL_DIFF` | Fund Accounting | 1 | 2 | 2 | 2 |
| R4 | `CCY_MISMATCH` | Trade Support | 0 | 1 | 1 | 0 |
| R4 | `FX_RATE_DIFF` | Treasury | 1 | 2 | 0 | 0 |
| R4 | `MISSING_EXTERNAL` | Trade Support | 1 | 0 | 0 | 1 |
| R4 | `MISSING_INTERNAL` | Trade Support | 1 | 0 | 0 | 0 |
| R4 | `PRICE_DIFF` | Pricing | 0 | 1 | 1 | 1 |
| R4 | `QTY_DIFF` | Trade Support | 2 | 3 | 5 | 4 |
| R4 | `SECURITY_ID_UNMAPPED` | Trade Support | 0 | 0 | 1 | 0 |
| R4 | `TIMING_EXPLAINED` | Trade Support | 0 | 2 | 0 | 0 |
| R4 | `VALUATION_INPUT_INVALID` | Pricing | 0 | 1 | 3 | 2 |
| R5 | `BOOK_COST_DIFF` | Fund Accounting | 5 | 8 | 10 | 8 |
| R5 | `CCY_MISMATCH` | Trade Support | 0 | 1 | 1 | 0 |
| R5 | `LOT_COST_DIFF` | Trade Support | 1 | 1 | 1 | 1 |
| R5 | `LOT_RELIEF_METHOD_MISMATCH` | Fund Accounting | 0 | 1 | 1 | 0 |
| R5 | `MANY_TO_ONE_AMBIGUOUS` | Trade Support | 1 | 0 | 0 | 0 |
| R5 | `MISSING_EXTERNAL` | Trade Support | 1 | 3 | 3 | 5 |
| R5 | `MISSING_INTERNAL` | Trade Support | 1 | 1 | 2 | 2 |
| R5 | `QTY_DIFF` | Trade Support | 0 | 1 | 3 | 2 |
| R5 | `SECURITY_ID_UNMAPPED` | Trade Support | 0 | 0 | 1 | 0 |

**Absolute USD effect by component (R4) and by reason (R5)**

| Type | Component or reason | 23 Dec | 24 Dec | 28 Dec | 29 Dec |
|---|---|---:|---:|---:|---:|
| R4 | `ACCRUAL` | 138.89 | 388.89 | 388.88 | 388.89 |
| R4 | `CCY_MISMATCH` | 0.00 | 6,000.00 | 6,000.00 | 0.00 |
| R4 | `FX` | 101.00 | 202.00 | 0.00 | 0.00 |
| R4 | `MISSING_EXTERNAL` | 7,000.00 | 0.00 | 0.00 | 5,500.00 |
| R4 | `MISSING_INTERNAL` | 15,000.00 | 0.00 | 0.00 | 0.00 |
| R4 | `PRICE` | 0.00 | 542.00 | 550.00 | 550.00 |
| R4 | `QTY` | 5,400.00 | 20,247.10 | 11,300.00 | 8,900.00 |
| R4 | `SECURITY_ID_UNMAPPED` | 0.00 | 0.00 | 750.00 | 0.00 |
| R5 | `BOOK_COST_DIFF` | 15,864.50 | 24,022.50 | 16,944.50 | 9,214.50 |
| R5 | `CCY_MISMATCH` | 0.00 | 5,000.00 | 5,000.00 | 0.00 |
| R5 | `LOT_COST_DIFF` | 12.50 | 12.50 | 12.50 | 12.50 |
| R5 | `LOT_RELIEF_METHOD_MISMATCH` | 0.00 | 800.00 | 300.00 | 0.00 |
| R5 | `MANY_TO_ONE_AMBIGUOUS` | 5,000.00 | 0.00 | 0.00 | 0.00 |
| R5 | `MISSING_EXTERNAL` | 2,080.00 | 12,080.00 | 12,880.00 | 19,080.00 |
| R5 | `MISSING_INTERNAL` | 11,250.00 | 2,080.00 | 7,080.00 | 6,500.00 |
| R5 | `QTY_DIFF` | 0.00 | 4,950.00 | 3,000.00 | 2,000.00 |
| R5 | `SECURITY_ID_UNMAPPED` | 0.00 | 0.00 | 600.00 | 0.00 |

**Breaks without a USD effect, because an input is missing or not positive**

| Type | Reason | 23 Dec | 24 Dec | 28 Dec | 29 Dec |
|---|---|---:|---:|---:|---:|
| R4 | `QTY_DIFF` | 0 | 0 | 1 | 1 |
| R4 | `VALUATION_INPUT_INVALID` | 0 | 1 | 3 | 2 |
| R5 | `BOOK_COST_DIFF` | 0 | 0 | 1 | 1 |

Two timing breaks were explained by trades after the cutoff on 24 December. One cleared the next business day; one was overdue on 29 December.

Do not add R5 effects together. A lot difference usually also gives a book-cost difference in the same position.

The rates reflect the number of injected cases. They are not a benchmark.

## Definition-of-done evidence

| Requirement | Test class and method | Result |
|---|---|---|
| Full Maven verification with PostgreSQL and Kafka Testcontainers | Maven `verify` | Pass, 361 tests, 0 skipped |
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
| Four days of both books for one fund, Kafka to breaks, equal to the truth | `BookSimulatorE2ETest.simulatedBooksReachLockedClosesAndALateCorrectionReopensThem` | Pass |
| Break details validate against the schema | `BookSimulatorE2ETest.simulatedBooksReachLockedClosesAndALateCorrectionReopensThem`; `BookReconciliationE2ETest.breaksKeepTheirIdentityAcrossDaysAndOverdueTimingBlocksSignOff` | Pass |
| An overdue timing break refuses PREPARE until it has commentary | `BookReconciliationE2ETest.breaksKeepTheirIdentityAcrossDaysAndOverdueTimingBlocksSignOff` | Pass |
| Missing book feeds block only R4 and R5 | `BookReconciliationE2ETest.missingBookFeedsBlockOnlyTheBookReconciliations` | Pass |
| Duplicate inputs exclude only their own position | `BookReconciliationE2ETest.duplicateInputsExcludeOnlyTheirOwnPosition` | Pass |
| A late accounting correction raises one exception per affected close; reopen and lock give version 2; version 1 is unchanged | `BookSimulatorE2ETest.simulatedBooksReachLockedClosesAndALateCorrectionReopensThem` | Pass |
| Bridge effects add up to the market-value difference | `BookEvaluationTest.threeSeedsEqualTheLabelledTruth`; `BookPropertiesTest.marketValueDifferenceIsTheSumOfUnroundedEffects` | Pass |
| Books scenario in Compose | Manual quickstart run | Pass, no automated test |

## What testing changed

- A lock per fund and date allowed a late record for one date to affect another date's close. The service now takes one advisory lock per fund. BUILD, synthetic, the cross-date concurrency tests `c8ApproveAndLateFeedSerializeAcrossDatesInBothOrders`, `c9ConcurrentLateRecordsForLockedDatesShareAuditChainSafely`, and `c10ConcurrentEpisodeRebuildsForTwoDatesConverge` fail when that fund lock is switched off.
- Open exceptions were checked at PREPARE but could remain open through APPROVE. The approval guard rechecks assigned open exceptions. Proof: `h1ApproveExceptionGuardRunsAfterTransitionRoleAndStateChecks`.
- Transaction start time did not reliably order runs that completed out of order. `run_seq` is assigned under the fund lock and drives latest-run and episode selection. Proof: `c11LatestCompleteRunUsesCommitSequenceAfterOlderTransactionFinishesLast`.
- The matcher passes rescanned full lists, so time grew about fourfold when records doubled. Each pass now looks records up by bucket. Proof: identical result hash before and after, plus the day-one oracle and simulator evaluation.
- Outbox rows could be selected in an order different from state changes. The publisher claims rows by sequence under one publisher lock. Proof: `f1ApproveAndLockEventsPreserveTheirWriteOrderTwentyTimes` and `c6TwoPublisherInstancesPreservePerKeyOrderAndPublishEveryEventOnce`.
- As first designed, the overdue rule could never fire: the reason changed on the next day and the episode ended. Quantity and timing differences now share one break key. Proof: `OverdueTimingOracleTest.timingFollowsTheFirstReasonAcrossCloses`.
- As first designed, the relief-method check could report FIFO against FIFO. It now runs only when the methods differ. Proof: `TaxLotOracleTest.sameMethodNeverDiagnosesMismatch`.
- The ranking of split groups used an amount that lots do not have, so a clear best group would have looked ambiguous. Lots are now ranked by quantity. Proof: `BookMatcherTest.splitUsesQuantityResidual`.
- After each record, a source was evaluated once for every reconciliation type that uses it. It is now evaluated once. Proof: `IngestIntegrationTest.oneRecordEvaluatesItsSharedSourceOnce`.

## Limits

General:

- Not covered: real custodian formats such as SWIFT or ISO 20022, corporate actions, schema registry, OAuth 2.0, NAV, and load testing. The reports and API do not provide an operator UI.
- Effects are converted to USD for materiality and attribution. There is no reporting currency for breaks.
- Greedy matching is not globally optimal. Matching cost is quadratic within a bucket, so a single very large bucket would be slow.
- Data is synthetic only. Kafka is a single broker in Compose and Testcontainers.
- Compose keeps PostgreSQL data only for the life of its container, and the service creates its schema at startup, so restart the service if the database container is recreated.
- The service processes one fund serially, while separate funds may proceed concurrently.

Two-book reconciliation:

- A relief-method mismatch is recognized only on the day the books diverge. On later days the lot differences return as separate breaks (in the scenario: one break on 24 December, three on 28 December).
- A trade after the cutoff is explained only in R4. In R5 it appears as a missing lot and a book-cost difference.
- A lot that pairs with a different lot on a later day gets a new break key.
- Long lots only. Amortization, realized gains, wash sales, several accounting bases, ACT/ACT, and the end-of-February rule of 30/360 US are not covered.
- Not in the simulated scenario: SPECIFIC_ID relief and missing security terms (both covered by fixtures), `MANY_TO_ONE_UNRESOLVED` for lots (covered by a unit test), and duplicate accounting positions (no automated test).
- The random-input lot test has no sales, so the relief-method check is covered by fixtures and the scenario only.
- The simulated end-to-end test covers one fund. The evaluation covers all three without a database.

## Deferred

No scope cuts were made in this release. Possible next steps are minimum-cost assignment, OAuth 2.0, and a user interface.
