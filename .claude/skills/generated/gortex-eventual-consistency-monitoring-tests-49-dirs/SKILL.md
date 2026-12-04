---
name: gortex-eventual-consistency-monitoring-tests-49-dirs
description: "Work in the eventual-consistency-monitoring/tests +49 dirs area — 844 symbols across 64 files (78% cohesion)"
---

# eventual-consistency-monitoring/tests +49 dirs

844 symbols | 64 files | 78% cohesion

## When to Use

Use this skill when working on files in:
- ``
- `external-call::dep:github.com/stretchr/testify/assert`
- `external-call::dep:github.com/stretchr/testify/require`
- `src/features/audit-trail/contracts/audit-trail.types.go`
- `src/features/audit-trail/domain/machines/audit-trail.machine.go`
- `src/features/audit-trail/domain/rules/audit-trail.rules.go`
- `src/features/audit-trail/tests/audit_trail_integration_test.go`
- `src/features/audit-trail/tests/audit_trail_unit_test.go`
- `src/features/backpressure/domain/rules/backpressure.rules.go`
- `src/features/backpressure/tests/backpressure_test.go`
- `src/features/cdc-integration/domain/rules/cdc.rules.go`
- `src/features/cdc-integration/tests/cdc_rules_test.go`
- `src/features/consumer-groups/domain/rules/consumer-groups.rules.go`
- `src/features/cqrs/contracts/cqrs.types.go`
- `src/features/cqrs/domain/machines/cqrs.machine.go`
- `src/features/cqrs/domain/rules/cqrs.rules.go`
- `src/features/cqrs/tests/cqrs_integration_test.go`
- `src/features/cqrs/tests/cqrs_unit_test.go`
- `src/features/dead-letter-handling/domain/rules/dead-letter-handling.rules.go`
- `src/features/distributed-tracing/domain/rules/distributed-tracing.rules.go`
- `src/features/distributed-tracing/tests/distributed_tracing_unit_test.go`
- `src/features/domain-event-design/tests/domain_event_design_integration_test.go`
- `src/features/encryption/contracts/encryption.schema.go`
- `src/features/encryption/contracts/encryption.types.go`
- `src/features/encryption/domain/machines/encryption.machine.go`
- `src/features/encryption/tests/encryption_integration_test.go`
- `src/features/encryption/tests/encryption_unit_test.go`
- `src/features/event-authorization/contracts/event-authorization.schema.go`
- `src/features/event-authorization/contracts/event-authorization.types.go`
- `src/features/event-authorization/domain/machines/event-authorization.machine.go`
- `src/features/event-authorization/domain/rules/event-authorization.rules.go`
- `src/features/event-authorization/tests/event_authorization_integration_test.go`
- `src/features/event-authorization/tests/event_authorization_unit_test.go`
- `src/features/event-operations-dashboard/contracts/event-operations-dashboard.schema.go`
- `src/features/event-operations-dashboard/contracts/event-operations-dashboard.types.go`
- `src/features/event-operations-dashboard/domain/machines/event-operations-dashboard.machine.go`
- `src/features/event-operations-dashboard/tests/event_operations_dashboard_integration_test.go`
- `src/features/event-operations-dashboard/tests/event_operations_dashboard_unit_test.go`
- `src/features/event-ordering-protection/domain/machines/event-ordering-protection.machine.go`
- `src/features/eventual-consistency-monitoring/contracts/eventual-consistency-monitoring.types.go`
- `src/features/eventual-consistency-monitoring/domain/rules/eventual-consistency-monitoring.rules.go`
- `src/features/eventual-consistency-monitoring/index.go`
- `src/features/eventual-consistency-monitoring/infrastructure/adapters/eventual-consistency-monitoring.postgres.repository.adapter.go`
- `src/features/eventual-consistency-monitoring/service/eventual-consistency-monitoring.service.go`
- `src/features/eventual-consistency-monitoring/tests/eventual_consistency_monitoring_integration_test.go`
- `src/features/eventual-consistency-monitoring/tests/eventual_consistency_monitoring_service_test.go`
- `src/features/eventual-consistency-monitoring/tests/eventual_consistency_monitoring_unit_test.go`
- `src/features/idempotent-consumers/infrastructure/adapters/idempotent-consumers.memory.repository.adapter.go`
- `src/features/materialized-views/contracts/materialized-views.schema.go`
- `src/features/materialized-views/contracts/materialized-views.types.go`
- `src/features/materialized-views/domain/machines/materialized-views.machine.go`
- `src/features/materialized-views/domain/rules/materialized-views.rules.go`
- `src/features/materialized-views/tests/materialized_views_machine_test.go`
- `src/features/materialized-views/tests/materialized_views_rules_test.go`
- `src/features/offset-management/domain/rules/offset-management.rules.go`
- `src/features/replay-mechanism/domain/rules/replay.rules.go`
- `src/features/replay-mechanism/tests/replay_test.go`
- `src/features/retry-topics/domain/rules/retry-topics.rules.go`
- `src/features/schema-evolution/contracts/schema-evolution.types.go`
- `src/features/schema-evolution/domain/machines/schema-evolution.machine.go`
- `src/features/schema-evolution/domain/rules/schema-evolution.rules.go`
- `src/features/schema-evolution/tests/schema_evolution_integration_test.go`
- `src/features/schema-evolution/tests/schema_evolution_unit_test.go`
- `src/infra/chassis/health.go`

## Key Files

| File | Symbols |
|------|---------|
| `` | Split, bool, HasPrefix, Int, NewRequest, ... |
| `external-call::dep:github.com/stretchr/testify/assert` | github.com/stretchr/testify/assert |
| `external-call::dep:github.com/stretchr/testify/require` | github.com/stretchr/testify/require |
| `src/features/audit-trail/contracts/audit-trail.types.go` | VerificationStatus |
| `src/features/audit-trail/domain/machines/audit-trail.machine.go` | expectedSeq, CanTransitionCheckpointStatus, current, ClassifyVerificationOutcome, actualSeq, ... |
| `src/features/audit-trail/domain/rules/audit-trail.rules.go` | computed, raw, signingSecret, lower, rootHash, ... |
| `src/features/audit-trail/tests/audit_trail_integration_test.go` | t, repo, r1, verifyOut, r2, ... |
| `src/features/audit-trail/tests/audit_trail_unit_test.go` | t, err, raw, err, TestNormalizeIngestAuditRecordInput, ... |
| `src/features/backpressure/domain/rules/backpressure.rules.go` | healthyForSeconds, ComputeConfirmedConcurrency, signal, heapFraction, limit, ... |
| `src/features/backpressure/tests/backpressure_test.go` | t, TestRuleComputeDecreasedConcurrency_Floor, result, t, t, ... |
| `src/features/cdc-integration/domain/rules/cdc.rules.go` | action, EvaluateWALCircuitBreaker, secondsToFull, genRateBytesPerSec, remainingBytes, ... |
| `src/features/cdc-integration/tests/cdc_rules_test.go` | closure@79, closure@86, t, TestCDCRules_EvaluateWALCircuitBreaker |
| `src/features/consumer-groups/domain/rules/consumer-groups.rules.go` | durationMs, threshold, VerifyBatchProcessingWatchdog |
| `src/features/cqrs/contracts/cqrs.types.go` | CommandStatus, ConsistencyResolution |
| `src/features/cqrs/domain/machines/cqrs.machine.go` | existing, DetermineReplayOutcome, target, CanTransitionCommand, current, ... |
| `src/features/cqrs/domain/rules/cqrs.rules.go` | minVersion, expectedVersion, EvaluateConsistencyResolution, viewVersion, ValidateExpectedVersion, ... |
| `src/features/cqrs/tests/cqrs_integration_test.go` | svc, cmdPayload, keyRec, TestCQRS_PostgresLifecycleAndIdempotency, err, ... |
| `src/features/cqrs/tests/cqrs_unit_test.go` | verified, TestConsistencyToken_MintAndVerify, TestCanTransitionCommand, match1, t, ... |
| `src/features/dead-letter-handling/domain/rules/dead-letter-handling.rules.go` | currentRedrives, DetermineNextQuarantineStatus, success, maxRedrives |
| `src/features/distributed-tracing/domain/rules/distributed-tracing.rules.go` | ClassifyLinkingMode, queueWaitMillis, isBatch |
| `src/features/distributed-tracing/tests/distributed_tracing_unit_test.go` | mode, child, t, link, TestClassifyLinkingMode, ... |
| `src/features/domain-event-design/tests/domain_event_design_integration_test.go` | eventType, err, svc, conflictCmd, catalogEntry, ... |
| `src/features/encryption/contracts/encryption.schema.go` | publicID, publicID, ValidateKEKPublicID, ValidateCSAPublicID |
| `src/features/encryption/contracts/encryption.types.go` | DecryptOutcome |
| `src/features/encryption/domain/machines/encryption.machine.go` | current, next, EvaluateDecryptOutcome, isEntitled, CanTransitionDEKState, ... |
| `src/features/encryption/tests/encryption_integration_test.go` | TestEncryption_PostgresLifecycleAndCryptoShredding, err, closure@163, shreddedDecOutput, db, ... |
| `src/features/encryption/tests/encryption_unit_test.go` | t, t, t, cHex, TestCanTransitionDEKState, ... |
| `src/features/event-authorization/contracts/event-authorization.schema.go` | publicID, ValidatePolicyPublicID |
| `src/features/event-authorization/contracts/event-authorization.types.go` | ExternalID, Operation, PolicyName, PrincipalID, ResourceType, ... |
| `src/features/event-authorization/domain/machines/event-authorization.machine.go` | CanTransitionPolicyState, allowed, exists |
| `src/features/event-authorization/domain/rules/event-authorization.rules.go` | pattern, policyOp, matched, resourceName, matchedAllowPolicy, ... |
| `src/features/event-authorization/tests/event_authorization_integration_test.go` | closure@173, err, ctx, db, err, ... |
| `src/features/event-authorization/tests/event_authorization_unit_test.go` | err, t, decDeny, decDefault, TestEventAuthorizationContracts_Normalization, ... |
| `src/features/event-operations-dashboard/contracts/event-operations-dashboard.schema.go` | publicID, ValidateHopPublicID |
| `src/features/event-operations-dashboard/contracts/event-operations-dashboard.types.go` | ReportHopTelemetryInput, PauseReason, FlowName, SourceService, OldestHeldAgeSeconds, ... |
| `src/features/event-operations-dashboard/domain/machines/event-operations-dashboard.machine.go` | CanTransitionHopStatus, next, current, exists, allowed |
| `src/features/event-operations-dashboard/tests/event_operations_dashboard_integration_test.go` | closure@125, ctx, closure@110, flowName, TestEventOpsDashboard_PhysicalCheckConstraints, ... |
| `src/features/event-operations-dashboard/tests/event_operations_dashboard_unit_test.go` | t, TestEventOpsDashboard_ContractsNormalization, sev, broken, action, ... |
| `src/features/event-ordering-protection/domain/machines/event-ordering-protection.machine.go` | CanDrainSequence, nextEventVersion, currentVersion |
| `src/features/eventual-consistency-monitoring/contracts/eventual-consistency-monitoring.types.go` | QueryErrorOccurred, TenantID, AggregateID, TargetShardsFailed, ReplicaLagThreshold, ... |
| `src/features/eventual-consistency-monitoring/domain/rules/eventual-consistency-monitoring.rules.go` | in, healAttempts, freshnessLagMs, offsetLag, maxAllowed, ... |
| `src/features/eventual-consistency-monitoring/index.go` | db, NewPostgresConsistencyRepositoryAdapter, repo, ConsistencyRepositoryPort, NewConsistencyService, ... |
| `src/features/eventual-consistency-monitoring/infrastructure/adapters/eventual-consistency-monitoring.postgres.repository.adapter.go` | NewPostgresConsistencyRepositoryAdapter, db |
| `src/features/eventual-consistency-monitoring/service/eventual-consistency-monitoring.service.go` | incident, err, repo, attempts, incidentID, ... |
| `src/features/eventual-consistency-monitoring/tests/eventual_consistency_monitoring_integration_test.go` | repo, TestECM_PostgresLifecycleAndStateTransitions, viewName, res, healed, ... |
| `src/features/eventual-consistency-monitoring/tests/eventual_consistency_monitoring_service_test.go` | id2, id, TestAttemptHealing_NotFound, err, TestAttemptHealing_UsesPersistedAttempts, ... |
| `src/features/eventual-consistency-monitoring/tests/eventual_consistency_monitoring_unit_test.go` | TestSchemaNormalizer_SilenceExpiry, TestThreeValuedConsistency_Mismatch_VersionLag, res, TestRepeatHealBreaker, t, ... |
| `src/features/idempotent-consumers/infrastructure/adapters/idempotent-consumers.memory.repository.adapter.go` | RecordInbox, record, key, exists |
| `src/features/materialized-views/contracts/materialized-views.schema.go` | in |
| `src/features/materialized-views/contracts/materialized-views.types.go` | ExpectedSeq, AggregateType, ViewName, CorrelationID, AggregateSeq, ... |
| `src/features/materialized-views/domain/machines/materialized-views.machine.go` | current, validTransitions, next, Transition, allowed, ... |
| `src/features/materialized-views/domain/rules/materialized-views.rules.go` | FormatConsistencyToken, EvaluatePeriodEventApplication, hasher, lag, CalculateContributionDelta, ... |
| `src/features/materialized-views/tests/materialized_views_machine_test.go` | next, TestViewRebuildStateMachine_ValidTransitions, err, err, err, ... |
| `src/features/materialized-views/tests/materialized_views_rules_test.go` | now, firstEval, err, err, invalidSLO, ... |
| `src/features/offset-management/domain/rules/offset-management.rules.go` | shiftBy, currentOffset, ComputeFastForwardOffset, logEndOffset, target, ... |
| `src/features/replay-mechanism/domain/rules/replay.rules.go` | currentOffset, endOffset, IsCaughtUp |
| `src/features/replay-mechanism/tests/replay_test.go` | TestRuleIsCaughtUp, t |
| `src/features/retry-topics/domain/rules/retry-topics.rules.go` | baseMs, CalculateJitteredBackoff, n, jitter, multiplier, ... |
| `src/features/schema-evolution/contracts/schema-evolution.types.go` | IncidentClass |
| `src/features/schema-evolution/domain/machines/schema-evolution.machine.go` | CanTransitionDualPublish, current, target |
| `src/features/schema-evolution/domain/rules/schema-evolution.rules.go` | definition, EvaluateTransitiveCompatibility, occurrencesInWindow, candidateFingerprint, past, ... |
| `src/features/schema-evolution/tests/schema_evolution_integration_test.go` | incRec, dpInput, dpRec, subject, TestSchemaEvolution_PostgresLifecycleAndGating, ... |
| `src/features/schema-evolution/tests/schema_evolution_unit_test.go` | TestEvaluateConsumerReadiness_AllReady, err, t, fp3, TestEvaluateConsumerReadiness_UnreadyConsumer, ... |
| `src/infra/chassis/health.go` | SetLive, val |

## Connected Communities

- **event-driven-communication/tests +24 dirs** (65 cross-edges)
- **testcontainers-go/modules +34 dirs** (22 cross-edges)
- **multi-tenant-event-isolation/tests +29 dirs** (22 cross-edges)
- **v1/handlers +21 dirs** (22 cross-edges)
- **. +19 dirs** (16 cross-edges)
- **infrastructure/adapters +22 dirs · Sprintf** (11 cross-edges)
- **distributed-tracing/contracts +36 dirs** (10 cross-edges)
- **infrastructure/adapters +22 dirs · Getenv** (9 cross-edges)
- **idempotent-consumers/contracts +36 dirs** (9 cross-edges)
- **. +7 dirs · VerifyConsistencyToken** (5 cross-edges)
- **event-versioning/contracts +8 dirs** (5 cross-edges)
- **features/domain-event-design · BuildCanonicalEnvelope** (4 cross-edges)
- **schema-evolution/contracts +5 dirs** (4 cross-edges)
- **backpressure/contracts +46 dirs** (4 cross-edges)
- **features/event-operations-dashboard · TriageFlow** (3 cross-edges)
- **features/audit-trail · CreateCheckpoint** (2 cross-edges)
- **. +7 dirs · EncryptField** (2 cross-edges)
- **features/audit-trail · IngestAuditRecord** (2 cross-edges)
- **features/schema-evolution · NewService** (2 cross-edges)
- **features/cqrs · NewService** (2 cross-edges)
- **features/audit-trail · NewAuditTrailService** (2 cross-edges)
- **features/eventual-consistency-monitoring · EvaluateIncidentLifecycle** (1 cross-edges)
- **v1/handlers +4 dirs** (1 cross-edges)
- **v1/handlers +10 dirs** (1 cross-edges)
- **. +7 dirs · ValidateSagaStepOrdering** (1 cross-edges)
- **features/encryption · KEKRecord** (1 cross-edges)
- **v1/handlers +2 dirs · RegisterEventAuthorizationRoutes** (1 cross-edges)
- **. +3 dirs · RunMigrations** (1 cross-edges)
- **features/encryption · ShredSubject** (1 cross-edges)
- **observability/metrics +1 dirs** (1 cross-edges)
- **event-versioning/tests +4 dirs** (1 cross-edges)
- **. +2 dirs** (1 cross-edges)
- **v1/handlers +2 dirs · RegisterEventOperationsDashboar…** (1 cross-edges)
- **v1/handlers +1 dirs** (1 cross-edges)
- **shared/utils +11 dirs** (1 cross-edges)

## How to Explore

```
analyze(operation:"communities", id:"community-240")
explore(operation:"context", task:"understand eventual-consistency-monitoring/tests +49 dirs", format:"gcx")
```

_`format: "gcx"` returns the [GCX1 compact wire format](../../docs/wire-format.md) — round-trippable, ~27% fewer tokens than JSON. Drop it for JSON output; agents using `@gortex/wire` or the Go `github.com/gortexhq/gcx-go` package decode either._
