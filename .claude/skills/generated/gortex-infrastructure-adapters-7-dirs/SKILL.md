---
name: gortex-infrastructure-adapters-7-dirs
description: "Work in the infrastructure/adapters +7 dirs area — 189 symbols across 10 files (82% cohesion)"
---

# infrastructure/adapters +7 dirs

189 symbols | 10 files | 82% cohesion

## When to Use

Use this skill when working on files in:
- `src/api/rest/v1/handlers/offset-management.handler.go`
- `src/api/rest/v1/routers/offset-management.router.go`
- `src/features/offset-management/contracts/offset-management.types.go`
- `src/features/offset-management/index.go`
- `src/features/offset-management/infrastructure/adapters/offset-management.memory.repository.adapter.go`
- `src/features/offset-management/infrastructure/adapters/offset-management.postgres.repository.adapter.go`
- `src/features/offset-management/infrastructure/ports/offset-management.repository.port.go`
- `src/features/offset-management/service/offset-management.service.go`
- `src/features/offset-management/tests/offset_bounds_test.go`
- `src/features/offset-management/tests/offset_management_integration_test.go`

## Key Files

| File | Symbols |
|------|---------|
| `src/api/rest/v1/handlers/offset-management.handler.go` | NewOffsetManagementHandler, feat |
| `src/api/rest/v1/routers/offset-management.router.go` | mux, h, feat, RegisterOffsetManagementRoutes, repo |
| `src/features/offset-management/contracts/offset-management.types.go` | CreatedAt, OperationType, Partition, SourceService, TenantID, ... |
| `src/features/offset-management/index.go` | ctx, Service, OffsetManagementFeature, repo, input, ... |
| `src/features/offset-management/infrastructure/adapters/offset-management.memory.repository.adapter.go` | MemoryOffsetManagementAdapter, rec, ctx, RecordAuditLog, groupID, ... |
| `src/features/offset-management/infrastructure/adapters/offset-management.postgres.repository.adapter.go` | row, scanErr, partition, topic, db, ... |
| `src/features/offset-management/infrastructure/ports/offset-management.repository.port.go` | OffsetManagementRepositoryPort |
| `src/features/offset-management/service/offset-management.service.go` | NewOffsetManagementService, repo |
| `src/features/offset-management/tests/offset_bounds_test.go` | got, closure@35, svc, rewind, got, ... |
| `src/features/offset-management/tests/offset_management_integration_test.go` | t, db, TestOffsetManagement_Integration_PostgresAdapterLifecycle, rec2, topic, ... |

## Connected Communities

- **v1/handlers +21 dirs** (11 cross-edges)
- **idempotent-consumers/contracts +36 dirs** (4 cross-edges)
- **infrastructure/adapters +22 dirs · Sprintf** (3 cross-edges)
- **distributed-tracing/contracts +36 dirs** (2 cross-edges)
- **testcontainers-go/modules +34 dirs** (2 cross-edges)
- **infrastructure/adapters +6 dirs** (2 cross-edges)
- **shared/utils +11 dirs** (1 cross-edges)
- **backpressure/contracts +46 dirs** (1 cross-edges)
- **. +4 dirs** (1 cross-edges)
- **v1/handlers +10 dirs** (1 cross-edges)

## How to Explore

```
analyze(operation:"communities", id:"community-270")
explore(operation:"context", task:"understand infrastructure/adapters +7 dirs", format:"gcx")
```

_`format: "gcx"` returns the [GCX1 compact wire format](../../docs/wire-format.md) — round-trippable, ~27% fewer tokens than JSON. Drop it for JSON output; agents using `@gortex/wire` or the Go `github.com/gortexhq/gcx-go` package decode either._
