---
name: gortex-shared-utils-11-dirs
description: "Work in the shared/utils +11 dirs area — 173 symbols across 13 files (59% cohesion)"
---

# shared/utils +11 dirs

173 symbols | 13 files | 59% cohesion

## When to Use

Use this skill when working on files in:
- ``
- `src/features/backpressure/tests/backpressure_integration_test.go`
- `src/features/consumer-groups/tests/consumer_groups_integration_test.go`
- `src/features/dead-letter-handling/tests/dead_letter_handling_real_integration_test.go`
- `src/features/event-ordering-protection/tests/event_ordering_protection_integration_test.go`
- `src/features/event-versioning/tests/event_versioning_integration_test.go`
- `src/features/idempotent-consumers/tests/idempotent_consumers_integration_test.go`
- `src/features/offset-management/tests/offset_management_integration_test.go`
- `src/features/replay-mechanism/tests/replay_integration_test.go`
- `src/features/retry-topics/tests/retry_policy_integration_test.go`
- `src/features/transactional-outbox/tests/transactional_outbox_integration_test.go`
- `src/shared/utils/id.utils.go`
- `src/shared/utils/utils_test.go`

## Key Files

| File | Symbols |
|------|---------|
| `` | Contains |
| `src/features/backpressure/tests/backpressure_integration_test.go` | dbState, err, corrUUID, dbLimit, svc, ... |
| `src/features/consumer-groups/tests/consumer_groups_integration_test.go` | t, err, t, db, ctx, ... |
| `src/features/dead-letter-handling/tests/dead_letter_handling_real_integration_test.go` | TestDeadLetterHandling_Integration_PhysicalCheckConstraints, err, db, err, t, ... |
| `src/features/event-ordering-protection/tests/event_ordering_protection_integration_test.go` | closure@64, err, db, ctx, tenantID, ... |
| `src/features/event-versioning/tests/event_versioning_integration_test.go` | ctx, closure@66, testUUID, closure@85, closure@104, ... |
| `src/features/idempotent-consumers/tests/idempotent_consumers_integration_test.go` | TestIdempotentConsumers_Integration_PhysicalCheckConstraints, closure@65, ctx, closure@45, closure@85, ... |
| `src/features/offset-management/tests/offset_management_integration_test.go` | auditPubID, getOffsetTestDB, db, t, dbURL, ... |
| `src/features/replay-mechanism/tests/replay_integration_test.go` | closure@46, closure@112, tenantID, closure@90, t, ... |
| `src/features/retry-topics/tests/retry_policy_integration_test.go` | tenantID, publicID, TestRetryPolicy_Integration_PhysicalCheckConstraints, closure@85, testUUID, ... |
| `src/features/transactional-outbox/tests/transactional_outbox_integration_test.go` | TestTransactionalOutbox_Integration_PhysicalCheckConstraints, ctx, closure@97, t, tenantID, ... |
| `src/shared/utils/id.utils.go` | randomStr, GenerateUUIDv7, prefix, err, val, ... |
| `src/shared/utils/utils_test.go` | TestGenerateUUIDv7, val, err, err, t, ... |

## Connected Communities

- **. +19 dirs** (25 cross-edges)
- **testcontainers-go/modules +34 dirs** (15 cross-edges)
- **v1/handlers +21 dirs** (15 cross-edges)
- **infrastructure/adapters +22 dirs · Getenv** (13 cross-edges)
- **infrastructure/adapters +22 dirs · Sprintf** (12 cross-edges)
- **distributed-tracing/contracts +36 dirs** (3 cross-edges)
- **multi-tenant-event-isolation/tests +23 dirs** (2 cross-edges)
- **features/transactional-outbox · TestTransactionalOutbox_Integra…** (2 cross-edges)
- **event-driven-communication/tests +24 dirs** (2 cross-edges)
- **v1/handlers +5 dirs · TestBackpressure_Integration_Co…** (1 cross-edges)
- **v1/handlers +10 dirs** (1 cross-edges)
- **v1/handlers +6 dirs** (1 cross-edges)

## How to Explore

```
analyze(operation:"communities", id:"community-317")
explore(operation:"context", task:"understand shared/utils +11 dirs", format:"gcx")
```

_`format: "gcx"` returns the [GCX1 compact wire format](../../docs/wire-format.md) — round-trippable, ~27% fewer tokens than JSON. Drop it for JSON output; agents using `@gortex/wire` or the Go `github.com/gortexhq/gcx-go` package decode either._
