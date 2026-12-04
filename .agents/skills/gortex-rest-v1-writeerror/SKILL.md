---
name: gortex-rest-v1-writeerror
description: "Work in the rest/v1 · writeError area — 192 symbols across 4 files (77% cohesion)"
---

# rest/v1 · writeError

192 symbols | 4 files | 77% cohesion

## When to Use

Use this skill when working on files in:
- `src/api/rest/v1/handlers/eventual-consistency-monitoring.handler.go`
- `src/api/rest/v1/handlers/service_error.go`
- `src/api/rest/v1/handlers/tenant_scope_handler_test.go`
- `src/api/rest/v1/routers/eventual-consistency-monitoring.router.go`

## Key Files

| File | Symbols |
|------|---------|
| `src/api/rest/v1/handlers/eventual-consistency-monitoring.handler.go` | r, w, w, err, msg, ... |
| `src/api/rest/v1/handlers/service_error.go` | fallbackCode, msg, classifyServiceError, err, msg, ... |
| `src/api/rest/v1/handlers/tenant_scope_handler_test.go` | t, cases, c, closure@62, TestMissingTenantScopeReturns400 |
| `src/api/rest/v1/routers/eventual-consistency-monitoring.router.go` | svc, RegisterConsistencyMonitoringRoutes, db, mux, h |

## Entry Points

- `src/api/rest/v1/handlers/eventual-consistency-monitoring.handler.go::ConsistencyMonitoringHandler.HandleObserveWatermark`

## Connected Communities

- **v1/handlers +21 dirs** (53 cross-edges)
- **event-driven-communication/tests +24 dirs** (4 cross-edges)
- **multi-tenant-event-isolation/tests +29 dirs** (4 cross-edges)
- **. +19 dirs** (4 cross-edges)
- **v1/handlers +5 dirs · TestDefaultMetricsAndMiddleware** (3 cross-edges)
- **eventual-consistency-monitoring/tests +49 dirs** (3 cross-edges)
- **shared/utils +11 dirs** (2 cross-edges)
- **backpressure/contracts +46 dirs** (2 cross-edges)
- **v1/handlers +10 dirs** (1 cross-edges)
- **testcontainers-go/modules +34 dirs** (1 cross-edges)

## How to Explore

```
analyze(operation:"communities", id:"community-175")
explore(operation:"context", task:"understand rest/v1 · writeError", format:"gcx")
relations(operation:"usages", target:{symbol:"src/api/rest/v1/handlers/eventual-consistency-monitoring.handler.go::ConsistencyMonitoringHandler.HandleObserveWatermark"}, format:"gcx")
```

_`format: "gcx"` returns the [GCX1 compact wire format](../../docs/wire-format.md) — round-trippable, ~27% fewer tokens than JSON. Drop it for JSON output; agents using `@gortex/wire` or the Go `github.com/gortexhq/gcx-go` package decode either._
