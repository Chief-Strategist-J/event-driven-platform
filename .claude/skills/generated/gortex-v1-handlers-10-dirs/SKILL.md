---
name: gortex-v1-handlers-10-dirs
description: "Work in the v1/handlers +10 dirs area — 334 symbols across 14 files (72% cohesion)"
---

# v1/handlers +10 dirs

334 symbols | 14 files | 72% cohesion

## When to Use

Use this skill when working on files in:
- ``
- `src/api/rest/v1/handlers/backpressure.handler.go`
- `src/api/rest/v1/handlers/consumer-groups.handler.go`
- `src/features/event-operations-dashboard/contracts/event-operations-dashboard.types.go`
- `src/features/event-operations-dashboard/infrastructure/adapters/event-operations-dashboard.postgres.repository.adapter.go`
- `src/features/replay-mechanism/contracts/replay.schema.go`
- `src/features/replay-mechanism/contracts/replay.types.go`
- `src/features/replay-mechanism/domain/rules/replay.rules.go`
- `src/features/replay-mechanism/index.go`
- `src/features/replay-mechanism/infrastructure/adapters/replay.postgres.repository.adapter.go`
- `src/features/replay-mechanism/infrastructure/ports/replay.repository.port.go`
- `src/features/replay-mechanism/service/replay.service.go`
- `src/features/replay-mechanism/tests/replay_integration_test.go`
- `src/features/replay-mechanism/tests/replay_test.go`

## Key Files

| File | Symbols |
|------|---------|
| `` | Is |
| `src/api/rest/v1/handlers/backpressure.handler.go` | err, isBackpressureValidationError, e |
| `src/api/rest/v1/handlers/consumer-groups.handler.go` | err, d, isConsumerGroupsDomainError |
| `src/features/event-operations-dashboard/contracts/event-operations-dashboard.types.go` | IncidentSeverity |
| `src/features/event-operations-dashboard/infrastructure/adapters/event-operations-dashboard.postgres.repository.adapter.go` | publicID, ctx, err, sev, row, ... |
| `src/features/replay-mechanism/contracts/replay.schema.go` | err, input, input, ValidateCreateReplayRunInput, input |
| `src/features/replay-mechanism/contracts/replay.types.go` | TenantID, Scope, CorrelationID, TenantID, TenantID, ... |
| `src/features/replay-mechanism/domain/rules/replay.rules.go` | EvaluateEffectDecision, mode |
| `src/features/replay-mechanism/index.go` | repo, ReplayFeature, Service, NewReplayFeature |
| `src/features/replay-mechanism/infrastructure/adapters/replay.postgres.repository.adapter.go` | NewReplayPostgresRepositoryAdapter, db |
| `src/features/replay-mechanism/infrastructure/ports/replay.repository.port.go` | ReplayRepositoryPort |
| `src/features/replay-mechanism/service/replay.service.go` | generated, audit, reason, err, span, ... |
| `src/features/replay-mechanism/tests/replay_integration_test.go` | svc, offset, mutErr, dbURL, getReplayTestDB, ... |
| `src/features/replay-mechanism/tests/replay_test.go` | run, end, ctx, err, t, ... |

## Connected Communities

- **v1/handlers +21 dirs** (60 cross-edges)
- **testcontainers-go/modules +34 dirs** (14 cross-edges)
- **shared/utils +11 dirs** (14 cross-edges)
- **multi-tenant-event-isolation/tests +29 dirs** (8 cross-edges)
- **infrastructure/adapters +22 dirs · Sprintf** (6 cross-edges)
- **backpressure/contracts +46 dirs** (4 cross-edges)
- **distributed-tracing/contracts +36 dirs** (3 cross-edges)
- **infrastructure/adapters +22 dirs · Getenv** (2 cross-edges)
- **eventual-consistency-monitoring/tests +49 dirs** (2 cross-edges)
- **idempotent-consumers/contracts +36 dirs** (2 cross-edges)
- **. +19 dirs** (2 cross-edges)
- **event-driven-communication/tests +24 dirs** (1 cross-edges)
- **features/replay-mechanism · ResolveEffectMode** (1 cross-edges)
- **features/replay-mechanism · TestMachineTransition_Lifecycle** (1 cross-edges)

## How to Explore

```
analyze(operation:"communities", id:"community-305")
explore(operation:"context", task:"understand v1/handlers +10 dirs", format:"gcx")
```

_`format: "gcx"` returns the [GCX1 compact wire format](../../docs/wire-format.md) — round-trippable, ~27% fewer tokens than JSON. Drop it for JSON output; agents using `@gortex/wire` or the Go `github.com/gortexhq/gcx-go` package decode either._
