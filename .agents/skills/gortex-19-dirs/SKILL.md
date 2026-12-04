---
name: gortex-19-dirs
description: "Work in the . +19 dirs area — 621 symbols across 20 files (66% cohesion)"
---

# . +19 dirs

621 symbols | 20 files | 66% cohesion

## When to Use

Use this skill when working on files in:
- ``
- `src/features/cqrs/infrastructure/adapters/cqrs.postgres.repository.adapter.go`
- `src/features/distributed-tracing/infrastructure/adapters/distributed-tracing.postgres.repository.adapter.go`
- `src/features/domain-event-design/infrastructure/adapters/domain-event-design.postgres.repository.adapter.go`
- `src/features/event-authorization/contracts/event-authorization.types.go`
- `src/features/event-authorization/service/event-authorization.service.go`
- `src/features/event-driven-communication/contracts/event-driven-communication.types.go`
- `src/features/event-driven-communication/infrastructure/adapters/event-driven-communication.postgres.repository.adapter.go`
- `src/features/event-driven-communication/tests/event_driven_communication_unit_test.go`
- `src/features/eventual-consistency-monitoring/contracts/eventual-consistency-monitoring.types.go`
- `src/features/eventual-consistency-monitoring/infrastructure/adapters/eventual-consistency-monitoring.postgres.repository.adapter.go`
- `src/features/materialized-views/contracts/materialized-views.types.go`
- `src/features/materialized-views/infrastructure/adapters/materialized-views.postgres.repository.adapter.go`
- `src/features/materialized-views/infrastructure/ports/materialized-views.repository.port.go`
- `src/features/materialized-views/service/materialized-views.service.go`
- `src/features/schema-evolution/contracts/schema-evolution.types.go`
- `src/features/schema-evolution/infrastructure/adapters/schema-evolution.postgres.repository.adapter.go`
- `src/features/schema-evolution/infrastructure/ports/schema-evolution.repository.port.go`
- `src/infra/database/tests/error_mapper_test.go`
- `src/shared/errors/application.error.go`

## Key Files

| File | Symbols |
|------|---------|
| `` | Sleep |
| `src/features/cqrs/infrastructure/adapters/cqrs.postgres.repository.adapter.go` | ctx, span, tenantID, span, ctx, ... |
| `src/features/distributed-tracing/infrastructure/adapters/distributed-tracing.postgres.repository.adapter.go` | SaveSamplingPolicy, err, span, ctx, span, ... |
| `src/features/domain-event-design/infrastructure/adapters/domain-event-design.postgres.repository.adapter.go` | entry, now, ctx, span, err, ... |
| `src/features/event-authorization/contracts/event-authorization.types.go` | EvaluatedAt, Reason, MatchedPolicyID, EvaluateAccessOutput, Decision |
| `src/features/event-authorization/service/event-authorization.service.go` | ctx, ctx, auditRecord, ProvisionPolicy, publicID, ... |
| `src/features/event-driven-communication/contracts/event-driven-communication.types.go` | IsActive, StepType, SagaDefinition, TotalSteps, ExternalID, ... |
| `src/features/event-driven-communication/infrastructure/adapters/event-driven-communication.postgres.repository.adapter.go` | defID, ctx, ctx, ctx, tr, ... |
| `src/features/event-driven-communication/tests/event_driven_communication_unit_test.go` | ok, defID, GetSagaDefinition, def |
| `src/features/eventual-consistency-monitoring/contracts/eventual-consistency-monitoring.types.go` | CreatedAt, Status, SilenceStatus, SilenceRecord, ViewName, ... |
| `src/features/eventual-consistency-monitoring/infrastructure/adapters/eventual-consistency-monitoring.postgres.repository.adapter.go` | db, err, RecordDriftIncident, err, err, ... |
| `src/features/materialized-views/contracts/materialized-views.types.go` | AggregateType, PublicID, CreatedAt, ConsistencyToken, ViewName, ... |
| `src/features/materialized-views/infrastructure/adapters/materialized-views.postgres.repository.adapter.go` | ctx, UpsertPeriodLedger, RecordContribution, span, adjustment, ... |
| `src/features/materialized-views/infrastructure/ports/materialized-views.repository.port.go` | ViewRepositoryPort |
| `src/features/materialized-views/service/materialized-views.service.go` | err, err, requiredSeq, err, normalized, ... |
| `src/features/schema-evolution/contracts/schema-evolution.types.go` | TenantID, ZeroLagDays, LegacyTopic, Version, SourceService, ... |
| `src/features/schema-evolution/infrastructure/adapters/schema-evolution.postgres.repository.adapter.go` | ctx, ctx, ctx, subjectName, record, ... |
| `src/features/schema-evolution/infrastructure/ports/schema-evolution.repository.port.go` | SchemaEvolutionRepositoryPort |
| `src/infra/database/tests/error_mapper_test.go` | TestDatabaseErrorMapper_MapsNamedConstraintsToApplicationErrors, tc, closure@77, t, testCases |
| `src/shared/errors/application.error.go` | Error |

## Connected Communities

- **v1/handlers +21 dirs** (33 cross-edges)
- **infrastructure/adapters +22 dirs · MapDatabaseError** (32 cross-edges)
- **backpressure/contracts +46 dirs** (28 cross-edges)
- **event-driven-communication/tests +24 dirs** (15 cross-edges)
- **testcontainers-go/modules +34 dirs** (12 cross-edges)
- **multi-tenant-event-isolation/tests +29 dirs** (9 cross-edges)
- **infrastructure/adapters +22 dirs · Sprintf** (7 cross-edges)
- **eventual-consistency-monitoring/tests +49 dirs** (7 cross-edges)
- **infrastructure/adapters +6 dirs** (6 cross-edges)
- **multi-tenant-event-isolation/tests +23 dirs** (5 cross-edges)
- **features/event-authorization · FindMatchingPolicies** (2 cross-edges)
- **. +3 dirs · EvaluateRetryDecision** (1 cross-edges)
- **. +7 dirs · ValidateSagaStepOrdering** (1 cross-edges)
- **distributed-tracing/contracts +36 dirs** (1 cross-edges)
- **event-versioning/contracts +8 dirs** (1 cross-edges)
- **v1/handlers +10 dirs** (1 cross-edges)
- **idempotent-consumers/contracts +36 dirs** (1 cross-edges)
- **features/materialized-views** (1 cross-edges)

## How to Explore

```
analyze(operation:"communities", id:"community-308")
explore(operation:"context", task:"understand . +19 dirs", format:"gcx")
```

_`format: "gcx"` returns the [GCX1 compact wire format](../../docs/wire-format.md) — round-trippable, ~27% fewer tokens than JSON. Drop it for JSON output; agents using `@gortex/wire` or the Go `github.com/gortexhq/gcx-go` package decode either._
