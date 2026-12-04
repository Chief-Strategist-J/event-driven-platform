---
name: gortex-multi-tenant-event-isolation-tests-29-dirs
description: "Work in the multi-tenant-event-isolation/tests +29 dirs area — 698 symbols across 45 files (76% cohesion)"
---

# multi-tenant-event-isolation/tests +29 dirs

698 symbols | 45 files | 76% cohesion

## When to Use

Use this skill when working on files in:
- ``
- `src/features/audit-trail/contracts/audit-trail.schema.go`
- `src/features/audit-trail/contracts/audit-trail.types.go`
- `src/features/audit-trail/tests/audit_trail_unit_test.go`
- `src/features/backpressure/contracts/backpressure.schema.go`
- `src/features/backpressure/contracts/backpressure.types.go`
- `src/features/backpressure/tests/backpressure_test.go`
- `src/features/cdc-integration/contracts/cdc.schema.go`
- `src/features/cdc-integration/contracts/cdc.types.go`
- `src/features/cqrs/contracts/cqrs.schema.go`
- `src/features/cqrs/contracts/cqrs.types.go`
- `src/features/dead-letter-handling/domain/rules/dead-letter-handling.rules.go`
- `src/features/distributed-tracing/service/distributed-tracing.service.go`
- `src/features/encryption/contracts/encryption.schema.go`
- `src/features/encryption/contracts/encryption.types.go`
- `src/features/encryption/domain/rules/encryption.rules.go`
- `src/features/encryption/service/encryption.service.go`
- `src/features/encryption/tests/encryption_unit_test.go`
- `src/features/event-authorization/contracts/event-authorization.schema.go`
- `src/features/event-authorization/contracts/event-authorization.types.go`
- `src/features/event-operations-dashboard/contracts/event-operations-dashboard.schema.go`
- `src/features/event-operations-dashboard/contracts/event-operations-dashboard.types.go`
- `src/features/event-ordering-protection/contracts/event-ordering-protection.schema.go`
- `src/features/event-ordering-protection/domain/machines/event-ordering-protection.machine.go`
- `src/features/event-schema-registry/contracts/event-schema-registry.schema.go`
- `src/features/event-versioning/domain/rules/event-versioning.rules.go`
- `src/features/event-versioning/tests/event_versioning_rules_test.go`
- `src/features/eventual-consistency-monitoring/contracts/eventual-consistency-monitoring.schema.go`
- `src/features/eventual-consistency-monitoring/contracts/eventual-consistency-monitoring.types.go`
- `src/features/materialized-views/contracts/materialized-views.schema.go`
- `src/features/materialized-views/contracts/materialized-views.types.go`
- `src/features/multi-tenant-event-isolation/contracts/tenant.schema.go`
- `src/features/multi-tenant-event-isolation/contracts/tenant.types.go`
- `src/features/multi-tenant-event-isolation/domain/rules/tenant.rules.go`
- `src/features/multi-tenant-event-isolation/service/multi_tenant.service.go`
- `src/features/multi-tenant-event-isolation/tests/tenant_ingress_suspended_test.go`
- `src/features/multi-tenant-event-isolation/tests/tenant_isolation_integration_test.go`
- `src/features/multi-tenant-event-isolation/tests/tenant_rules_test.go`
- `src/features/partitioning-strategy/contracts/partition.schema.go`
- `src/features/partitioning-strategy/contracts/partition.types.go`
- `src/features/replay-mechanism/contracts/replay.schema.go`
- `src/features/replay-mechanism/contracts/replay.types.go`
- `src/features/schema-evolution/contracts/schema-evolution.schema.go`
- `src/features/schema-evolution/contracts/schema-evolution.types.go`
- `src/shared/errors/application.error.go`

## Key Files

| File | Symbols |
|------|---------|
| `` | TrimSpace, error, ToUpper |
| `src/features/audit-trail/contracts/audit-trail.schema.go` | NormalizeQueryAuditInput, err, in, in, in, ... |
| `src/features/audit-trail/contracts/audit-trail.types.go` | CorrelationID, ComplianceClass, OccurredAt, AuditorID, IngestAuditRecordInput, ... |
| `src/features/audit-trail/tests/audit_trail_unit_test.go` | TestNormalizeCreateCheckpointInput_Validation, in, t, err |
| `src/features/backpressure/contracts/backpressure.schema.go` | ValidateReportSaturationInput, input, ValidateGetBackpressureStateInput, input, ValidateReportRecoveryInput |
| `src/features/backpressure/contracts/backpressure.types.go` | Signal, SourceService, TenantID, DependencyID, TenantID, ... |
| `src/features/backpressure/tests/backpressure_test.go` | err, t, t, TestSchemaValidation_MissingDependencyID, TestSchemaValidation_NormalizesWhitespace, ... |
| `src/features/cdc-integration/contracts/cdc.schema.go` | raw, externalID, connName, raw, NormalizeRegisterConnectorInput, ... |
| `src/features/cdc-integration/contracts/cdc.types.go` | CorrelationID, SourceService, SlotName, CorrelationID, ConnectorName, ... |
| `src/features/cqrs/contracts/cqrs.schema.go` | in, err, NormalizeAuthoritativeReadInput, NormalizeDispatchCommandInput, NormalizeResolveQueryInput, ... |
| `src/features/cqrs/contracts/cqrs.types.go` | PrincipalID, PrincipalID, CorrelationID, AggregateType, ConsistencyTokenRaw, ... |
| `src/features/dead-letter-handling/domain/rules/dead-letter-handling.rules.go` | code, errorCode, IsMessageDefect |
| `src/features/distributed-tracing/service/distributed-tracing.service.go` | validateCoverageCommand, cmd, v, name |
| `src/features/encryption/contracts/encryption.schema.go` | NormalizeDecryptFieldInput, in, NormalizeBlindIndexInput, NormalizeShredSubjectInput, NormalizeEncryptFieldInput, ... |
| `src/features/encryption/contracts/encryption.types.go` | SchemaVersion, EncryptFieldInput, TenantID, AADContext, AggregateID, ... |
| `src/features/encryption/domain/rules/encryption.rules.go` | ctx, formatted, BuildAAD |
| `src/features/encryption/service/encryption.service.go` | span, norm, hash, GenerateBlindIndex, ctx, ... |
| `src/features/encryption/tests/encryption_unit_test.go` | t, norm, t, errInvalid, TestNormalizeEncryptFieldInput_Validation, ... |
| `src/features/event-authorization/contracts/event-authorization.schema.go` | pubID, now, NormalizeEvaluateAccessInput, tID, NormalizeCreatePolicyInput, ... |
| `src/features/event-authorization/contracts/event-authorization.types.go` | ExternalID, TenantID, SourceService, Operation, CorrelationID, ... |
| `src/features/event-operations-dashboard/contracts/event-operations-dashboard.schema.go` | by, NormalizeReportHopTelemetryInput, corrID, in, corrID, ... |
| `src/features/event-operations-dashboard/contracts/event-operations-dashboard.types.go` | TriageFlowInput, CorrelationID, SourceService, IncidentID, TenantID, ... |
| `src/features/event-ordering-protection/contracts/event-ordering-protection.schema.go` | ValidateIngestEventSequence, in, m, err |
| `src/features/event-ordering-protection/domain/machines/event-ordering-protection.machine.go` | from, to, HeldKeyState, TransitionHeldKeyState |
| `src/features/event-schema-registry/contracts/event-schema-registry.schema.go` | ValidateRegisterSchemaInput |
| `src/features/event-versioning/domain/rules/event-versioning.rules.go` | in, in, err, ValidateUpcasterDefinition, ValidateRegisterSchemaInput, ... |
| `src/features/event-versioning/tests/event_versioning_rules_test.go` | t, TestEventVersioning_Tier0_UpcasterSequentialStepsValidation, tc, tests, closure@178 |
| `src/features/eventual-consistency-monitoring/contracts/eventual-consistency-monitoring.schema.go` | in, NormalizeObserveWatermarkInput, now, NormalizeRegisterSilenceInput, err, ... |
| `src/features/eventual-consistency-monitoring/contracts/eventual-consistency-monitoring.types.go` | ViewName, SourceService, CorrelationID, ExternalID, RegisterSilenceInput, ... |
| `src/features/materialized-views/contracts/materialized-views.schema.go` | err, out, err, err, in, ... |
| `src/features/materialized-views/contracts/materialized-views.types.go` | CorrelationID, InitiateRebuildInput, RebuildID, ActiveTableName, TenantID, ... |
| `src/features/multi-tenant-event-isolation/contracts/tenant.schema.go` | homeRegion, normalizedAllowed, key, correlationID, tenantID, ... |
| `src/features/multi-tenant-event-isolation/contracts/tenant.types.go` | AllowedRegions, RetentionClass, TenantID, HomeRegion, CorrelationID, ... |
| `src/features/multi-tenant-event-isolation/domain/rules/tenant.rules.go` | EvaluateLifecycleState, state, ValidateEnvelopeConsistency, input |
| `src/features/multi-tenant-event-isolation/service/multi_tenant.service.go` | storeErr, shredErr, machine, norm, ctx, ... |
| `src/features/multi-tenant-event-isolation/tests/tenant_ingress_suspended_test.go` | c, err, repo, svc, env, ... |
| `src/features/multi-tenant-event-isolation/tests/tenant_isolation_integration_test.go` | machine, svc, closure@169, db, ctx, ... |
| `src/features/multi-tenant-event-isolation/tests/tenant_rules_test.go` | TestTenantRules_ValidateEnvelopeConsistency, closure@24, t, closure@11, closure@37 |
| `src/features/partitioning-strategy/contracts/partition.schema.go` | in, in, NormalizeInitiateMigrationInput, err, out, ... |
| `src/features/partitioning-strategy/contracts/partition.types.go` | Partitions, TopicName, TopicClass, TenantID, TopicClass, ... |
| `src/features/replay-mechanism/contracts/replay.schema.go` | err, ValidatePromoteReplayInput, ValidateAdvanceReplayInput, ValidateRunID, input, ... |
| `src/features/replay-mechanism/contracts/replay.types.go` | Reason, RunID, CorrelationID, CorrelationID, Reason, ... |
| `src/features/schema-evolution/contracts/schema-evolution.schema.go` | in, NormalizeInitiateDualPublishInput, err, err, NormalizeRegisterSchemaInput, ... |
| `src/features/schema-evolution/contracts/schema-evolution.types.go` | CorrelationID, SubjectName, ErrorMessage, ExternalID, InitiateDualPublishInput, ... |
| `src/shared/errors/application.error.go` | NewValidationError, details, message |

## Connected Communities

- **event-driven-communication/tests +24 dirs** (48 cross-edges)
- **backpressure/contracts +46 dirs** (15 cross-edges)
- **infrastructure/adapters +22 dirs · Sprintf** (11 cross-edges)
- **idempotent-consumers/contracts +36 dirs** (11 cross-edges)
- **v1/handlers +21 dirs** (10 cross-edges)
- **multi-tenant-event-isolation/tests +23 dirs** (9 cross-edges)
- **eventual-consistency-monitoring/tests +49 dirs** (8 cross-edges)
- **distributed-tracing/contracts +36 dirs** (4 cross-edges)
- **shared/utils +11 dirs** (4 cross-edges)
- **features/multi-tenant-event-isolation · Transition** (3 cross-edges)
- **. +7 dirs · EncryptField** (3 cross-edges)
- **event-versioning/contracts +8 dirs** (2 cross-edges)
- **testcontainers-go/modules +34 dirs** (2 cross-edges)
- **infrastructure/adapters +22 dirs · Getenv** (1 cross-edges)
- **. +19 dirs** (1 cross-edges)
- **features/multi-tenant-event-isolation · NewMultiTenantFeature** (1 cross-edges)
- **. +7 dirs · VerifyConsistencyToken** (1 cross-edges)
- **v1/handlers +10 dirs** (1 cross-edges)

## How to Explore

```
analyze(operation:"communities", id:"community-329")
explore(operation:"context", task:"understand multi-tenant-event-isolation/tests +29 dirs", format:"gcx")
```

_`format: "gcx"` returns the [GCX1 compact wire format](../../docs/wire-format.md) — round-trippable, ~27% fewer tokens than JSON. Drop it for JSON output; agents using `@gortex/wire` or the Go `github.com/gortexhq/gcx-go` package decode either._
