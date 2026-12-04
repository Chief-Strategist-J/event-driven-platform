---
name: gortex-event-versioning-contracts-8-dirs
description: "Work in the event-versioning/contracts +8 dirs area — 171 symbols across 10 files (76% cohesion)"
---

# event-versioning/contracts +8 dirs

171 symbols | 10 files | 76% cohesion

## When to Use

Use this skill when working on files in:
- ``
- `src/features/encryption/contracts/encryption.types.go`
- `src/features/encryption/service/encryption.service.go`
- `src/features/event-versioning/contracts/event-versioning.schema.go`
- `src/features/event-versioning/contracts/event-versioning.types.go`
- `src/features/event-versioning/domain/rules/event-versioning.rules.go`
- `src/features/event-versioning/service/event-versioning.service.go`
- `src/features/schema-evolution/domain/rules/schema-compatibility.rules.go`
- `src/features/transactional-outbox/contracts/transactional-outbox.types.go`
- `src/features/transactional-outbox/infrastructure/adapters/transactional-outbox.postgres.repository.adapter.go`

## Key Files

| File | Symbols |
|------|---------|
| `` | Unmarshal |
| `src/features/encryption/contracts/encryption.types.go` | DecryptedJSON, DecryptPayloadOutput, DecryptPayloadInput, TenantID, ShreddedReason, ... |
| `src/features/encryption/service/encryption.service.go` | err, out, f, err, err, ... |
| `src/features/event-versioning/contracts/event-versioning.schema.go` | m, ValidateRawJSON, err, data |
| `src/features/event-versioning/contracts/event-versioning.types.go` | TenantID, CompatibilityMode, CheckCompatibilityInput, CompatibilityCheckResult, NewSchema, ... |
| `src/features/event-versioning/domain/rules/event-versioning.rules.go` | prevReqList, prevSchemaDef, violations, newMap, violations, ... |
| `src/features/event-versioning/service/event-versioning.service.go` | err, CheckCompatibility, ctx, input, prevVersion, ... |
| `src/features/schema-evolution/domain/rules/schema-compatibility.rules.go` | prop, n, has, err, has, ... |
| `src/features/transactional-outbox/contracts/transactional-outbox.types.go` | CreatedAt, CausationID, AggregateType, Payload, Status, ... |
| `src/features/transactional-outbox/infrastructure/adapters/transactional-outbox.postgres.repository.adapter.go` | rec, rows, leaseExpiresAt, headersJSON, limit, ... |

## Connected Communities

- **idempotent-consumers/contracts +36 dirs** (7 cross-edges)
- **infrastructure/adapters +22 dirs · Sprintf** (5 cross-edges)
- **multi-tenant-event-isolation/tests +29 dirs** (2 cross-edges)
- **backpressure/contracts +46 dirs** (2 cross-edges)
- **distributed-tracing/contracts +36 dirs** (2 cross-edges)
- **eventual-consistency-monitoring/tests +49 dirs** (1 cross-edges)
- **multi-tenant-event-isolation/tests +23 dirs** (1 cross-edges)
- **v1/handlers +21 dirs** (1 cross-edges)
- **v1/handlers +10 dirs** (1 cross-edges)
- **features/encryption · ShredSubject** (1 cross-edges)
- **features/encryption · DecryptField** (1 cross-edges)

## How to Explore

```
analyze(operation:"communities", id:"community-318")
explore(operation:"context", task:"understand event-versioning/contracts +8 dirs", format:"gcx")
```

_`format: "gcx"` returns the [GCX1 compact wire format](../../docs/wire-format.md) — round-trippable, ~27% fewer tokens than JSON. Drop it for JSON output; agents using `@gortex/wire` or the Go `github.com/gortexhq/gcx-go` package decode either._
