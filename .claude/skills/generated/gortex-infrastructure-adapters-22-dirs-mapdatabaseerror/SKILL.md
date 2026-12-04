---
name: gortex-infrastructure-adapters-22-dirs-mapdatabaseerror
description: "Work in the infrastructure/adapters +22 dirs · MapDatabaseError area — 488 symbols across 24 files (76% cohesion)"
---

# infrastructure/adapters +22 dirs · MapDatabaseError

488 symbols | 24 files | 76% cohesion

## When to Use

Use this skill when working on files in:
- ``
- `src/features/audit-trail/infrastructure/adapters/audit-trail.postgres.repository.adapter.go`
- `src/features/cdc-integration/infrastructure/adapters/cdc_postgres.adapter.go`
- `src/features/consumer-groups/contracts/consumer-groups.types.go`
- `src/features/consumer-groups/domain/machines/consumer-groups.machine.go`
- `src/features/consumer-groups/infrastructure/adapters/consumer-groups.memory.repository.adapter.go`
- `src/features/consumer-groups/infrastructure/adapters/consumer-groups.postgres.repository.adapter.go`
- `src/features/dead-letter-handling/contracts/dead-letter-handling.types.go`
- `src/features/dead-letter-handling/infrastructure/adapters/dead-letter-handling.postgres.repository.adapter.go`
- `src/features/event-ordering-protection/contracts/event-ordering-protection.types.go`
- `src/features/event-ordering-protection/infrastructure/adapters/event-ordering-protection.postgres.repository.adapter.go`
- `src/features/event-versioning/contracts/event-versioning.types.go`
- `src/features/event-versioning/infrastructure/adapters/event-versioning.postgres.repository.adapter.go`
- `src/features/event-versioning/infrastructure/ports/event-versioning.repository.port.go`
- `src/features/eventual-consistency-monitoring/contracts/eventual-consistency-monitoring.types.go`
- `src/features/eventual-consistency-monitoring/infrastructure/adapters/eventual-consistency-monitoring.postgres.repository.adapter.go`
- `src/features/idempotent-consumers/infrastructure/adapters/idempotent-consumers.postgres.repository.adapter.go`
- `src/features/materialized-views/contracts/materialized-views.types.go`
- `src/features/materialized-views/infrastructure/adapters/materialized-views.postgres.repository.adapter.go`
- `src/features/retry-topics/contracts/retry-topics.types.go`
- `src/features/retry-topics/infrastructure/adapters/retry-topics.postgres.repository.adapter.go`
- `src/features/schema-evolution/contracts/schema-evolution.types.go`
- `src/features/schema-evolution/infrastructure/adapters/schema-evolution.postgres.repository.adapter.go`
- `src/infra/database/error_mapper.go`

## Key Files

| File | Symbols |
|------|---------|
| `` | Valid |
| `src/features/audit-trail/infrastructure/adapters/audit-trail.postgres.repository.adapter.go` | span, records, err, ctx, ctx, ... |
| `src/features/cdc-integration/infrastructure/adapters/cdc_postgres.adapter.go` | record, err, RegisterConnector, ctx |
| `src/features/consumer-groups/contracts/consumer-groups.types.go` | CreatedAt, AssignmentStrategy, CorrelationID, ID, InstanceID, ... |
| `src/features/consumer-groups/domain/machines/consumer-groups.machine.go` | next, TransitionMemberStatus, current |
| `src/features/consumer-groups/infrastructure/adapters/consumer-groups.memory.repository.adapter.go` | key, now, exists, member, existing, ... |
| `src/features/consumer-groups/infrastructure/adapters/consumer-groups.postgres.repository.adapter.go` | groupID, ctx, row, instID, row, ... |
| `src/features/dead-letter-handling/contracts/dead-letter-handling.types.go` | TenantID, NextOffset, ConsumerGroup, ConsumedOffsetRecord, OwnerEpoch, ... |
| `src/features/dead-letter-handling/infrastructure/adapters/dead-letter-handling.postgres.repository.adapter.go` | RecordAttempt, count, aggregateID, err, err, ... |
| `src/features/event-ordering-protection/contracts/event-ordering-protection.types.go` | IsHeld, OwnerEpoch, PayloadHash, AggregateSequenceTrackerRecord, ConsumerGroup, ... |
| `src/features/event-ordering-protection/infrastructure/adapters/event-ordering-protection.postgres.repository.adapter.go` | val, err, err, err, err, ... |
| `src/features/event-versioning/contracts/event-versioning.types.go` | PublicID, StreamName, SchemaVersion, TenantID, SourceService, ... |
| `src/features/event-versioning/infrastructure/adapters/event-versioning.postgres.repository.adapter.go` | streamName, rec, eventType, ctx, createdAt, ... |
| `src/features/event-versioning/infrastructure/ports/event-versioning.repository.port.go` | EventVersioningRepositoryPort |
| `src/features/eventual-consistency-monitoring/contracts/eventual-consistency-monitoring.types.go` | CheckType |
| `src/features/eventual-consistency-monitoring/infrastructure/adapters/eventual-consistency-monitoring.postgres.repository.adapter.go` | ctx, records, span, limit, rows, ... |
| `src/features/idempotent-consumers/infrastructure/adapters/idempotent-consumers.postgres.repository.adapter.go` | err, rows, record, RecordInbox, ctx, ... |
| `src/features/materialized-views/contracts/materialized-views.types.go` | Status, HeldReason, SourceService, PublicID, ExternalID, ... |
| `src/features/materialized-views/infrastructure/adapters/materialized-views.postgres.repository.adapter.go` | aggID, ctx, events, span, aggType, ... |
| `src/features/retry-topics/contracts/retry-topics.types.go` | FailureClassification |
| `src/features/retry-topics/infrastructure/adapters/retry-topics.postgres.repository.adapter.go` | err, GetDueRetryAttempts, classStr, limit, ctx, ... |
| `src/features/schema-evolution/contracts/schema-evolution.types.go` | EvolutionStatus, CompatibilityMode |
| `src/features/schema-evolution/infrastructure/adapters/schema-evolution.postgres.repository.adapter.go` | err, rows, mode, GetActiveConsumersForSubject, subjectName, ... |
| `src/infra/database/error_mapper.go` | appErr, MapDatabaseError, exists, mapped, pqErr, ... |

## Connected Communities

- **idempotent-consumers/contracts +36 dirs** (19 cross-edges)
- **backpressure/contracts +46 dirs** (7 cross-edges)
- **infrastructure/adapters +22 dirs · Sprintf** (6 cross-edges)
- **. +19 dirs** (5 cross-edges)
- **v1/handlers +21 dirs** (5 cross-edges)
- **v1/handlers +10 dirs** (3 cross-edges)
- **event-versioning/contracts +8 dirs** (3 cross-edges)
- **features/retry-topics · TestRetryPolicy_Tier0_StateMach…** (1 cross-edges)
- **infrastructure/adapters +6 dirs** (1 cross-edges)

## How to Explore

```
analyze(operation:"communities", id:"community-300")
explore(operation:"context", task:"understand infrastructure/adapters +22 dirs · MapDatabaseError", format:"gcx")
```

_`format: "gcx"` returns the [GCX1 compact wire format](../../docs/wire-format.md) — round-trippable, ~27% fewer tokens than JSON. Drop it for JSON output; agents using `@gortex/wire` or the Go `github.com/gortexhq/gcx-go` package decode either._
