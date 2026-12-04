---
name: gortex-v1-handlers-4-dirs
description: "Work in the v1/handlers +4 dirs area — 170 symbols across 6 files (79% cohesion)"
---

# v1/handlers +4 dirs

170 symbols | 6 files | 79% cohesion

## When to Use

Use this skill when working on files in:
- `src/api/rest/v1/handlers/cqrs.handler.go`
- `src/api/rest/v1/handlers/tenant_scope_handler_test.go`
- `src/api/rest/v1/routers/cqrs.router.go`
- `src/features/cqrs/contracts/cqrs.types.go`
- `src/features/cqrs/infrastructure/ports/cqrs.repository.port.go`
- `src/features/cqrs/service/cqrs.service.go`

## Key Files

| File | Symbols |
|------|---------|
| `src/api/rest/v1/handlers/cqrs.handler.go` | w, record, ctx, canonical, reqID, ... |
| `src/api/rest/v1/handlers/tenant_scope_handler_test.go` | GetIdempotencyRecord, UpsertAggregateMutation, key, CreateIdempotencyRecord, UpdateIdempotencyRecord, ... |
| `src/api/rest/v1/routers/cqrs.router.go` | RegisterCQRSRoutes, mux, h, db, svc |
| `src/features/cqrs/contracts/cqrs.types.go` | ExternalID, CorrelationID, ID, UpdatedAt, AggregateID, ... |
| `src/features/cqrs/infrastructure/ports/cqrs.repository.port.go` | CQRSRepositoryPort |
| `src/features/cqrs/service/cqrs.service.go` | norm, in, ctx, AuthoritativeRead, err |

## Entry Points

- `src/api/rest/v1/handlers/cqrs.handler.go::CQRSHandler.HandleDispatchCommand`
- `src/api/rest/v1/handlers/cqrs.handler.go::CQRSHandler.HandleAuthoritativeRead`

## Connected Communities

- **v1/handlers +21 dirs** (32 cross-edges)
- **multi-tenant-event-isolation/tests +29 dirs** (3 cross-edges)
- **v1/handlers +10 dirs** (2 cross-edges)
- **. +19 dirs** (2 cross-edges)
- **event-driven-communication/tests +24 dirs** (1 cross-edges)
- **shared/utils +11 dirs** (1 cross-edges)
- **features/cqrs · NewService** (1 cross-edges)
- **infrastructure/adapters +22 dirs · Sprintf** (1 cross-edges)

## How to Explore

```
analyze(operation:"communities", id:"community-170")
explore(operation:"context", task:"understand v1/handlers +4 dirs", format:"gcx")
relations(operation:"usages", target:{symbol:"src/api/rest/v1/handlers/cqrs.handler.go::CQRSHandler.HandleDispatchCommand"}, format:"gcx")
```

_`format: "gcx"` returns the [GCX1 compact wire format](../../docs/wire-format.md) — round-trippable, ~27% fewer tokens than JSON. Drop it for JSON output; agents using `@gortex/wire` or the Go `github.com/gortexhq/gcx-go` package decode either._
