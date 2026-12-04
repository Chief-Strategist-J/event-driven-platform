---
name: gortex-distributed-tracing-contracts-36-dirs
description: "Work in the distributed-tracing/contracts +36 dirs area — 289 symbols across 38 files (68% cohesion)"
---

# distributed-tracing/contracts +36 dirs

289 symbols | 38 files | 68% cohesion

## When to Use

Use this skill when working on files in:
- ``
- `src/features/backpressure/domain/machines/backpressure.machine.go`
- `src/features/backpressure/infrastructure/adapters/backpressure.memory.repository.adapter.go`
- `src/features/cdc-integration/tests/cdc_canary_reconciliation_test.go`
- `src/features/cqrs/domain/rules/cqrs.rules.go`
- `src/features/cqrs/tests/cqrs_unit_test.go`
- `src/features/dead-letter-handling/contracts/dead-letter-handling.schema.go`
- `src/features/dead-letter-handling/infrastructure/adapters/dead-letter-handling.memory.repository.adapter.go`
- `src/features/distributed-tracing/contracts/distributed-tracing.schema.go`
- `src/features/distributed-tracing/contracts/distributed-tracing.types.go`
- `src/features/distributed-tracing/domain/rules/distributed-tracing.rules.go`
- `src/features/distributed-tracing/index.go`
- `src/features/distributed-tracing/infrastructure/adapters/distributed-tracing.postgres.repository.adapter.go`
- `src/features/distributed-tracing/infrastructure/ports/distributed-tracing.repository.port.go`
- `src/features/distributed-tracing/service/distributed-tracing.service.go`
- `src/features/distributed-tracing/tests/distributed_tracing_unit_test.go`
- `src/features/domain-event-design/contracts/domain-event-design.schema.go`
- `src/features/domain-event-design/domain/rules/domain-event-design.rules.go`
- `src/features/domain-event-design/tests/domain_event_design_unit_test.go`
- `src/features/encryption/domain/rules/encryption.rules.go`
- `src/features/encryption/index.go`
- `src/features/encryption/service/encryption.service.go`
- `src/features/encryption/tests/encryption_unit_test.go`
- `src/features/event-authorization/contracts/event-authorization.schema.go`
- `src/features/event-driven-communication/tests/event_driven_communication_unit_test.go`
- `src/features/event-operations-dashboard/contracts/event-operations-dashboard.schema.go`
- `src/features/event-ordering-protection/domain/rules/event-ordering-protection.rules.go`
- `src/features/event-ordering-protection/infrastructure/adapters/event-ordering-protection.memory.repository.adapter.go`
- `src/features/event-versioning/infrastructure/adapters/event-versioning.memory.repository.adapter.go`
- `src/features/eventual-consistency-monitoring/domain/rules/eventual-consistency-monitoring.rules.go`
- `src/features/eventual-consistency-monitoring/tests/eventual_consistency_monitoring_unit_test.go`
- `src/features/idempotent-consumers/contracts/idempotent-consumers.schema.go`
- `src/features/offset-management/infrastructure/adapters/offset-management.memory.repository.adapter.go`
- `src/features/replay-mechanism/domain/machines/replay.machine.go`
- `src/features/replay-mechanism/infrastructure/adapters/replay.memory.repository.adapter.go`
- `src/features/transactional-outbox/index.go`
- `src/features/transactional-outbox/infrastructure/adapters/transactional-outbox.memory.repository.adapter.go`
- `src/infra/chassis/lifecycle.go`

## Key Files

| File | Symbols |
|------|---------|
| `` | make, Sum256, Read, EncodeToString, sha256, ... |
| `src/features/backpressure/domain/machines/backpressure.machine.go` | AllowedEventsFrom, state, t, events, events |
| `src/features/backpressure/infrastructure/adapters/backpressure.memory.repository.adapter.go` | NewBackpressureMemoryRepositoryAdapter |
| `src/features/cdc-integration/tests/cdc_canary_reconciliation_test.go` | newMemoryCDCRepo |
| `src/features/cqrs/domain/rules/cqrs.rules.go` | h, ComputeRequestFingerprint, payload |
| `src/features/cqrs/tests/cqrs_unit_test.go` | t, fp2, TestComputeRequestFingerprint, fp1, fp3 |
| `src/features/dead-letter-handling/contracts/dead-letter-handling.schema.go` | errorCode, sum, failureReason, raw, ComputeErrorFingerprint |
| `src/features/dead-letter-handling/infrastructure/adapters/dead-letter-handling.memory.repository.adapter.go` | NewMemoryDeadLetterRepositoryAdapter |
| `src/features/distributed-tracing/contracts/distributed-tracing.schema.go` | Context, InjectTraceContextResult, Carrier, ExtractTraceContextResult, SourceService, ... |
| `src/features/distributed-tracing/contracts/distributed-tracing.types.go` | CorrelationID, CreatedAt, TraceID, HopSource, ExternalID, ... |
| `src/features/distributed-tracing/domain/rules/distributed-tracing.rules.go` | flags, ctx, flags, FormatW3CTraceparent |
| `src/features/distributed-tracing/index.go` | repo, db, NewService |
| `src/features/distributed-tracing/infrastructure/adapters/distributed-tracing.postgres.repository.adapter.go` | db, NewPostgresDistributedTracingAdapter |
| `src/features/distributed-tracing/infrastructure/ports/distributed-tracing.repository.port.go` | DistributedTracingRepositoryPort |
| `src/features/distributed-tracing/service/distributed-tracing.service.go` | err, ctx, attachAsLink, ctx, w3c, ... |
| `src/features/distributed-tracing/tests/distributed_tracing_unit_test.go` | memoryTracingRepo, err, t, TestTracingServiceLifecycle, policies, ... |
| `src/features/domain-event-design/contracts/domain-event-design.schema.go` | b, prefix, GeneratePublicID |
| `src/features/domain-event-design/domain/rules/domain-event-design.rules.go` | hash, ComputeCausalPathHash, causationID, depth, eventID, ... |
| `src/features/domain-event-design/tests/domain_event_design_unit_test.go` | newMemoryRepo |
| `src/features/encryption/domain/rules/encryption.rules.go` | err, GenerateNonce, nonce |
| `src/features/encryption/index.go` | masterSecret, repo, NewEncryptionService, db, EncryptionService, ... |
| `src/features/encryption/service/encryption.service.go` | NewEncryptionService, sec, repo, sec, masterSecret, ... |
| `src/features/encryption/tests/encryption_unit_test.go` | cHex, errTampered, plaintext, err, aadValid, ... |
| `src/features/event-authorization/contracts/event-authorization.schema.go` | prefix, b, err, GeneratePublicID |
| `src/features/event-driven-communication/tests/event_driven_communication_unit_test.go` | newMemoryCommRepo |
| `src/features/event-operations-dashboard/contracts/event-operations-dashboard.schema.go` | GeneratePublicID, b, prefix, err |
| `src/features/event-ordering-protection/domain/rules/event-ordering-protection.rules.go` | sum, payload, ComputePayloadHash |
| `src/features/event-ordering-protection/infrastructure/adapters/event-ordering-protection.memory.repository.adapter.go` | NewMemoryEventOrderingAdapter |
| `src/features/event-versioning/infrastructure/adapters/event-versioning.memory.repository.adapter.go` | NewMemoryEventVersioningAdapter |
| `src/features/eventual-consistency-monitoring/domain/rules/eventual-consistency-monitoring.rules.go` | modularSum, h, sumBytes, keyInt, i, ... |
| `src/features/eventual-consistency-monitoring/tests/eventual_consistency_monitoring_unit_test.go` | TestMerkleBucketHash_NoXORCancellation, hashes2, keys2, t, keys1, ... |
| `src/features/idempotent-consumers/contracts/idempotent-consumers.schema.go` | payload, sum, ComputePayloadHash |
| `src/features/offset-management/infrastructure/adapters/offset-management.memory.repository.adapter.go` | NewMemoryOffsetManagementAdapter |
| `src/features/replay-mechanism/domain/machines/replay.machine.go` | AllowedEventsFrom, state, events, events, t |
| `src/features/replay-mechanism/infrastructure/adapters/replay.memory.repository.adapter.go` | NewReplayMemoryRepositoryAdapter |
| `src/features/transactional-outbox/index.go` | NewMemoryRepositoryAdapter |
| `src/features/transactional-outbox/infrastructure/adapters/transactional-outbox.memory.repository.adapter.go` | NewMemoryOutboxRepositoryAdapter |
| `src/infra/chassis/lifecycle.go` | NewLifecycle |

## Connected Communities

- **event-driven-communication/tests +24 dirs** (9 cross-edges)
- **eventual-consistency-monitoring/tests +49 dirs** (9 cross-edges)
- **v1/handlers +21 dirs** (6 cross-edges)
- **infrastructure/adapters +22 dirs · Sprintf** (6 cross-edges)
- **idempotent-consumers/contracts +36 dirs** (6 cross-edges)
- **testcontainers-go/modules +34 dirs** (5 cross-edges)
- **multi-tenant-event-isolation/tests +29 dirs** (4 cross-edges)
- **. +7 dirs · VerifyConsistencyToken** (3 cross-edges)
- **multi-tenant-event-isolation/tests +23 dirs** (2 cross-edges)
- **. +7 dirs · EncryptField** (2 cross-edges)
- **. +7 dirs · ValidateSagaStepOrdering** (1 cross-edges)
- **features/distributed-tracing · SanitizeAttributes** (1 cross-edges)
- **infra/chassis +1 dirs** (1 cross-edges)
- **v1/handlers +10 dirs** (1 cross-edges)
- **features/distributed-tracing · Evaluate** (1 cross-edges)
- **features/distributed-tracing · ParseW3CTraceparent** (1 cross-edges)

## How to Explore

```
analyze(operation:"communities", id:"community-215")
explore(operation:"context", task:"understand distributed-tracing/contracts +36 dirs", format:"gcx")
```

_`format: "gcx"` returns the [GCX1 compact wire format](../../docs/wire-format.md) — round-trippable, ~27% fewer tokens than JSON. Drop it for JSON output; agents using `@gortex/wire` or the Go `github.com/gortexhq/gcx-go` package decode either._
