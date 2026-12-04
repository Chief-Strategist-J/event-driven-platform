---
name: gortex-event-driven-communication-tests-24-dirs
description: "Work in the event-driven-communication/tests +24 dirs area — 598 symbols across 27 files (68% cohesion)"
---

# event-driven-communication/tests +24 dirs

598 symbols | 27 files | 68% cohesion

## When to Use

Use this skill when working on files in:
- ``
- `external-call::dep:github.com/google/uuid`
- `src/features/audit-trail/service/audit-trail.service.go`
- `src/features/audit-trail/tests/audit_trail_integration_test.go`
- `src/features/cqrs/contracts/cqrs.types.go`
- `src/features/cqrs/service/cqrs.service.go`
- `src/features/cqrs/tests/cqrs_integration_test.go`
- `src/features/distributed-tracing/tests/distributed_tracing_integration_test.go`
- `src/features/domain-event-design/service/domain-event-design.service.go`
- `src/features/encryption/infrastructure/adapters/encryption.postgres.repository.adapter.go`
- `src/features/event-driven-communication/contracts/event-driven-communication.schema.go`
- `src/features/event-driven-communication/domain/rules/event-driven-communication.rules.go`
- `src/features/event-driven-communication/index.go`
- `src/features/event-driven-communication/infrastructure/adapters/event-driven-communication.postgres.repository.adapter.go`
- `src/features/event-driven-communication/service/event-driven-communication.service.go`
- `src/features/event-driven-communication/tests/event_driven_communication_integration_test.go`
- `src/features/event-driven-communication/tests/event_driven_communication_unit_test.go`
- `src/features/eventual-consistency-monitoring/contracts/eventual-consistency-monitoring.schema.go`
- `src/features/eventual-consistency-monitoring/contracts/eventual-consistency-monitoring.types.go`
- `src/features/eventual-consistency-monitoring/domain/rules/eventual-consistency-monitoring.rules.go`
- `src/features/eventual-consistency-monitoring/service/eventual-consistency-monitoring.service.go`
- `src/features/eventual-consistency-monitoring/tests/eventual_consistency_monitoring_integration_test.go`
- `src/features/materialized-views/service/materialized-views.service.go`
- `src/features/materialized-views/tests/materialized_views_integration_test.go`
- `src/features/partitioning-strategy/tests/partition_integration_test.go`
- `src/features/schema-evolution/service/schema-evolution.service.go`
- `src/features/schema-evolution/tests/schema_evolution_integration_test.go`

## Key Files

| File | Symbols |
|------|---------|
| `` | Repeat, ReplaceAll |
| `external-call::dep:github.com/google/uuid` | github.com/google/uuid |
| `src/features/audit-trail/service/audit-trail.service.go` | pubID, accessID, ctx, in, ctx, ... |
| `src/features/audit-trail/tests/audit_trail_integration_test.go` | t, shardID, repo, closure@96, t, ... |
| `src/features/cqrs/contracts/cqrs.types.go` | DispatchCommandOutput, ResponsePayload, Status, ConsistencyToken, AggregateID, ... |
| `src/features/cqrs/service/cqrs.service.go` | tokenStr, tracer, currentVersion, keyHash, err, ... |
| `src/features/cqrs/tests/cqrs_integration_test.go` | getCQRSTestDB, db, ctx, err, closure@124, ... |
| `src/features/distributed-tracing/tests/distributed_tracing_integration_test.go` | ctx, covRes, TestDistributedTracing_PostgresLifecycle, repo, svcName, ... |
| `src/features/domain-event-design/service/domain-event-design.service.go` | ctx, fingerprint, parsed, err, cmd, ... |
| `src/features/encryption/infrastructure/adapters/encryption.postgres.repository.adapter.go` | err, err, span, dekPublicID, err, ... |
| `src/features/event-driven-communication/contracts/event-driven-communication.schema.go` | prefix, TenantID, State, SourceService, ExternalID, ... |
| `src/features/event-driven-communication/domain/rules/event-driven-communication.rules.go` | sec, ValidateTimeoutSeconds |
| `src/features/event-driven-communication/index.go` | NewService, repo, db |
| `src/features/event-driven-communication/infrastructure/adapters/event-driven-communication.postgres.repository.adapter.go` | NewPostgresEventCommunicationAdapter, db |
| `src/features/event-driven-communication/service/event-driven-communication.service.go` | NewEventCommunicationService, err, steps, err, corrUUID, ... |
| `src/features/event-driven-communication/tests/event_driven_communication_integration_test.go` | db, err, sagaName, t, startRes, ... |
| `src/features/event-driven-communication/tests/event_driven_communication_unit_test.go` | err, svc, err, TestSagaServiceLifecycle, startRes, ... |
| `src/features/eventual-consistency-monitoring/contracts/eventual-consistency-monitoring.schema.go` | in, NormalizeRunCheckSweepInput, in, NormalizeCanaryProbeInput, err, ... |
| `src/features/eventual-consistency-monitoring/contracts/eventual-consistency-monitoring.types.go` | DurationMs, SourceService, EvaluatedKeys, TenantID, PartitionID, ... |
| `src/features/eventual-consistency-monitoring/domain/rules/eventual-consistency-monitoring.rules.go` | unknown, CalculateCoverageRatio, mismatch, match, total |
| `src/features/eventual-consistency-monitoring/service/eventual-consistency-monitoring.service.go` | status, DispatchCanaryProbe, ctx, norm, probeID, ... |
| `src/features/eventual-consistency-monitoring/tests/eventual_consistency_monitoring_integration_test.go` | closure@71, db, ctx, t, closure@51, ... |
| `src/features/materialized-views/service/materialized-views.service.go` | span, ctx, delta, err, eventUUID, ... |
| `src/features/materialized-views/tests/materialized_views_integration_test.go` | aggID, fetched, db, gapEval, dupEval, ... |
| `src/features/partitioning-strategy/tests/partition_integration_test.go` | db, TestPartitionIntegration_PhysicalCheckConstraints, closure@89, adapter, db, ... |
| `src/features/schema-evolution/service/schema-evolution.service.go` | RegisterSchema, lineage, norm, violations, corrUUID, ... |
| `src/features/schema-evolution/tests/schema_evolution_integration_test.go` | cleanHex, db, hasRepoSpan, tenantID, tenantID, ... |

## Connected Communities

- **eventual-consistency-monitoring/tests +49 dirs** (89 cross-edges)
- **. +19 dirs** (45 cross-edges)
- **v1/handlers +21 dirs** (37 cross-edges)
- **testcontainers-go/modules +34 dirs** (28 cross-edges)
- **infrastructure/adapters +22 dirs · Sprintf** (24 cross-edges)
- **multi-tenant-event-isolation/tests +29 dirs** (16 cross-edges)
- **infrastructure/adapters +22 dirs · Getenv** (16 cross-edges)
- **distributed-tracing/contracts +36 dirs** (13 cross-edges)
- **idempotent-consumers/contracts +36 dirs** (9 cross-edges)
- **shared/utils +11 dirs** (9 cross-edges)
- **features/partitioning-strategy · MigrationRunbookRecord** (3 cross-edges)
- **. +7 dirs · ValidateSagaStepOrdering** (2 cross-edges)
- **features/schema-evolution · NewService** (2 cross-edges)
- **features/audit-trail · NewAuditTrailService** (2 cross-edges)
- **. +3 dirs · EvaluateRetryDecision** (2 cross-edges)
- **multi-tenant-event-isolation/tests +23 dirs** (2 cross-edges)
- **features/event-driven-communication · TestSagaStateMachineTransitions** (2 cross-edges)
- **infrastructure/adapters +22 dirs · MapDatabaseError** (2 cross-edges)
- **features/cqrs · NewService** (2 cross-edges)
- **observability/metrics +1 dirs** (1 cross-edges)
- **features/event-driven-communication · TriggerCompensation** (1 cross-edges)
- **features/distributed-tracing · Evaluate** (1 cross-edges)
- **features/domain-event-design · TestEventTypeValidation** (1 cross-edges)
- **features/cqrs · NormalizeRegisterSigningKeyInput** (1 cross-edges)
- **features/audit-trail · CreateCheckpoint** (1 cross-edges)
- **features/partitioning-strategy · NewService** (1 cross-edges)
- **features/schema-evolution · CheckSchemaCompatibility** (1 cross-edges)
- **features/event-driven-communication · SagaStepRecord** (1 cross-edges)
- **infrastructure/adapters +6 dirs** (1 cross-edges)
- **features/audit-trail · IngestAuditRecord** (1 cross-edges)

## How to Explore

```
analyze(operation:"communities", id:"community-210")
explore(operation:"context", task:"understand event-driven-communication/tests +24 dirs", format:"gcx")
```

_`format: "gcx"` returns the [GCX1 compact wire format](../../docs/wire-format.md) — round-trippable, ~27% fewer tokens than JSON. Drop it for JSON output; agents using `@gortex/wire` or the Go `github.com/gortexhq/gcx-go` package decode either._
