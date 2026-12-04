---
name: gortex-cdc-integration-tests-6-dirs
description: "Work in the cdc-integration/tests +6 dirs area — 182 symbols across 11 files (82% cohesion)"
---

# cdc-integration/tests +6 dirs

182 symbols | 11 files | 82% cohesion

## When to Use

Use this skill when working on files in:
- ``
- `src/features/cdc-integration/contracts/cdc.types.go`
- `src/features/cdc-integration/domain/rules/cdc.rules.go`
- `src/features/cdc-integration/index.go`
- `src/features/cdc-integration/index_test.go`
- `src/features/cdc-integration/infrastructure/adapters/cdc_postgres.adapter.go`
- `src/features/cdc-integration/infrastructure/adapters/mock_kafka_connect.adapter.go`
- `src/features/cdc-integration/service/cdc.service.go`
- `src/features/cdc-integration/tests/cdc_canary_reconciliation_test.go`
- `src/features/cdc-integration/tests/cdc_integration_test.go`
- `src/features/cdc-integration/tests/cdc_rules_test.go`

## Key Files

| File | Symbols |
|------|---------|
| `` | Warn, slog |
| `src/features/cdc-integration/contracts/cdc.types.go` | ConnectorName, ConnectorInventoryRecord, SourceService, State, Mode, ... |
| `src/features/cdc-integration/domain/rules/cdc.rules.go` | RetainedBytes, RecommendedAction, Tripped, sig, mode, ... |
| `src/features/cdc-integration/index.go` | db, connect, u, machine, Service, ... |
| `src/features/cdc-integration/index_test.go` | ok, TestConnectSelection, t, ok |
| `src/features/cdc-integration/infrastructure/adapters/cdc_postgres.adapter.go` | NewPostgresCDCRepositoryAdapter, db |
| `src/features/cdc-integration/infrastructure/adapters/mock_kafka_connect.adapter.go` | NewMockKafkaConnectAdapter |
| `src/features/cdc-integration/service/cdc.service.go` | trimmed, RegisterConnector, raw, PauseConnector, err, ... |
| `src/features/cdc-integration/tests/cdc_canary_reconciliation_test.go` | sentTime, connect, machine, TestCDCCanaryReconciliation_EndToEnd, connName, ... |
| `src/features/cdc-integration/tests/cdc_integration_test.go` | ctx, svc, t, closure@86, connName, ... |
| `src/features/cdc-integration/tests/cdc_rules_test.go` | t, TestCDCRules_ValidateSignalForMode, closure@63, closure@56, closure@70 |

## Connected Communities

- **multi-tenant-event-isolation/tests +29 dirs** (11 cross-edges)
- **infrastructure/adapters +22 dirs · Sprintf** (8 cross-edges)
- **shared/utils +11 dirs** (4 cross-edges)
- **infrastructure/adapters +22 dirs · Getenv** (4 cross-edges)
- **features/cdc-integration · TestCDCConnectorMachine_ValidTr…** (3 cross-edges)
- **event-driven-communication/tests +24 dirs** (3 cross-edges)
- **v1/handlers +21 dirs** (3 cross-edges)
- **testcontainers-go/modules +34 dirs** (2 cross-edges)
- **distributed-tracing/contracts +36 dirs** (2 cross-edges)
- **features/cdc-integration · ReconcileCanary** (1 cross-edges)
- **multi-tenant-event-isolation/tests +23 dirs** (1 cross-edges)
- **eventual-consistency-monitoring/tests +49 dirs** (1 cross-edges)

## How to Explore

```
analyze(operation:"communities", id:"community-198")
explore(operation:"context", task:"understand cdc-integration/tests +6 dirs", format:"gcx")
```

_`format: "gcx"` returns the [GCX1 compact wire format](../../docs/wire-format.md) — round-trippable, ~27% fewer tokens than JSON. Drop it for JSON output; agents using `@gortex/wire` or the Go `github.com/gortexhq/gcx-go` package decode either._
