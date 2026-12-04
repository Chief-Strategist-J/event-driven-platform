---
name: gortex-infrastructure-adapters-22-dirs-sprintf
description: "Work in the infrastructure/adapters +22 dirs · Sprintf area — 471 symbols across 26 files (65% cohesion)"
---

# infrastructure/adapters +22 dirs · Sprintf

471 symbols | 26 files | 65% cohesion

## When to Use

Use this skill when working on files in:
- ``
- `src/features/cdc-integration/contracts/cdc.types.go`
- `src/features/cdc-integration/infrastructure/adapters/cdc_postgres.adapter.go`
- `src/features/cdc-integration/infrastructure/adapters/kafka_connect_rest.adapter.go`
- `src/features/cdc-integration/infrastructure/adapters/mock_kafka_connect.adapter.go`
- `src/features/cqrs/contracts/cqrs.types.go`
- `src/features/cqrs/domain/rules/cqrs.rules.go`
- `src/features/cqrs/service/cqrs.service.go`
- `src/features/dead-letter-handling/infrastructure/adapters/dead-letter-handling.postgres.repository.adapter.go`
- `src/features/encryption/contracts/encryption.types.go`
- `src/features/encryption/infrastructure/adapters/encryption.postgres.repository.adapter.go`
- `src/features/encryption/service/encryption.service.go`
- `src/features/event-versioning/infrastructure/adapters/event-versioning.memory.repository.adapter.go`
- `src/features/event-versioning/tests/event_versioning_integration_test.go`
- `src/features/multi-tenant-event-isolation/contracts/tenant.types.go`
- `src/features/multi-tenant-event-isolation/infrastructure/adapters/inmemory_crypto.adapter.go`
- `src/features/multi-tenant-event-isolation/infrastructure/adapters/tenant_postgres.adapter.go`
- `src/features/multi-tenant-event-isolation/infrastructure/ports/tenant.repository.port.go`
- `src/features/multi-tenant-event-isolation/tests/tenant_ingress_suspended_test.go`
- `src/features/partitioning-strategy/contracts/partition.types.go`
- `src/features/partitioning-strategy/infrastructure/adapters/partition_postgres.adapter.go`
- `src/features/replay-mechanism/domain/rules/replay.rules.go`
- `src/features/replay-mechanism/tests/replay_test.go`
- `src/features/retry-topics/infrastructure/adapters/retry-topics.memory.repository.adapter.go`
- `src/features/transactional-outbox/infrastructure/adapters/transactional-outbox.postgres.repository.adapter.go`
- `src/shared/errors/application.error.go`

## Key Files

| File | Symbols |
|------|---------|
| `` | LimitReader, Unix, Error, After, Sprintf, ... |
| `src/features/cdc-integration/contracts/cdc.types.go` | CDCMode |
| `src/features/cdc-integration/infrastructure/adapters/cdc_postgres.adapter.go` | publicID, err, input, execErr, rec, ... |
| `src/features/cdc-integration/infrastructure/adapters/kafka_connect_rest.adapter.go` | attempts, attempts, retry, err, rdr, ... |
| `src/features/cdc-integration/infrastructure/adapters/mock_kafka_connect.adapter.go` | input, exists, CreateConnector |
| `src/features/cqrs/contracts/cqrs.types.go` | Data, Version, ConsistencyStatus, ResolveQueryOutput, ExpectedVersion |
| `src/features/cqrs/domain/rules/cqrs.rules.go` | signingString, mac, err, t, encoded, ... |
| `src/features/cqrs/service/cqrs.service.go` | resolution, token, err, norm, keyErr, ... |
| `src/features/dead-letter-handling/infrastructure/adapters/dead-letter-handling.postgres.repository.adapter.go` | headersJSON, record, Quarantine, ctx, err, ... |
| `src/features/encryption/contracts/encryption.types.go` | Nonce, SensitiveFields, TenantID, EncryptPayloadInput, EncryptedValue, ... |
| `src/features/encryption/infrastructure/adapters/encryption.postgres.repository.adapter.go` | dek, ctx, err, ctx, span, ... |
| `src/features/encryption/service/encryption.service.go` | cHex, dek, masterKEK, err, rawID, ... |
| `src/features/event-versioning/infrastructure/adapters/event-versioning.memory.repository.adapter.go` | chain, latest, streamName, fromVersion, version, ... |
| `src/features/event-versioning/tests/event_versioning_integration_test.go` | exists, t, closure@184, TestEventVersioning_Integration_PostgresAdapterUpcasterChain, eventType, ... |
| `src/features/multi-tenant-event-isolation/contracts/tenant.types.go` | QuarantineCount, CurrentHeldKeys, TenancyTier, MaxQuarantineLimit, Allowed, ... |
| `src/features/multi-tenant-event-isolation/infrastructure/adapters/inmemory_crypto.adapter.go` | encryptedData, err, err, key, plaintext, ... |
| `src/features/multi-tenant-event-isolation/infrastructure/adapters/tenant_postgres.adapter.go` | p, err, allowedStr, tenant, held, ... |
| `src/features/multi-tenant-event-isolation/infrastructure/ports/tenant.repository.port.go` | TenantRepositoryPort |
| `src/features/multi-tenant-event-isolation/tests/tenant_ingress_suspended_test.go` | RegisterTenant, fakeTenantRepo, GetTenant, tenant, UpdateLifecycleState, ... |
| `src/features/partitioning-strategy/contracts/partition.types.go` | MeasuredAt, MaxThroughputEPS, ExternalID, TopicName, MedianThroughputEPS, ... |
| `src/features/partitioning-strategy/infrastructure/adapters/partition_postgres.adapter.go` | migrationID, res, ctx, expectedVersion, tenantID, ... |
| `src/features/replay-mechanism/domain/rules/replay.rules.go` | GenerateReplayConsumerGroup, timestamp, targetProjection |
| `src/features/replay-mechanism/tests/replay_test.go` | now, t, TestRuleGenerateReplayConsumerGroup, grp, expected |
| `src/features/retry-topics/infrastructure/adapters/retry-topics.memory.repository.adapter.go` | checkKey, key, now, existing, uniqueKey, ... |
| `src/features/transactional-outbox/infrastructure/adapters/transactional-outbox.postgres.repository.adapter.go` | record, ctx, err, record, headersJSON, ... |
| `src/shared/errors/application.error.go` | Message, Retryable, NewInternalError, NewTimeoutError, message, ... |

## Connected Communities

- **v1/handlers +21 dirs** (16 cross-edges)
- **multi-tenant-event-isolation/tests +23 dirs** (11 cross-edges)
- **distributed-tracing/contracts +36 dirs** (10 cross-edges)
- **backpressure/contracts +46 dirs** (9 cross-edges)
- **. +7 dirs · EncryptField** (8 cross-edges)
- **event-driven-communication/tests +24 dirs** (8 cross-edges)
- **multi-tenant-event-isolation/tests +29 dirs** (5 cross-edges)
- **idempotent-consumers/contracts +36 dirs** (5 cross-edges)
- **shared/utils +11 dirs** (4 cross-edges)
- **infrastructure/adapters +6 dirs** (3 cross-edges)
- **. +7 dirs · VerifyConsistencyToken** (3 cross-edges)
- **. +19 dirs** (3 cross-edges)
- **event-versioning/tests +4 dirs** (2 cross-edges)
- **features/encryption · KEKRecord** (2 cross-edges)
- **event-versioning/contracts +8 dirs** (2 cross-edges)
- **observability/metrics +1 dirs** (2 cross-edges)
- **eventual-consistency-monitoring/tests +49 dirs** (2 cross-edges)
- **features/cdc-integration · TestCDCConnectorMachine_ValidTr…** (1 cross-edges)
- **testcontainers-go/modules +34 dirs** (1 cross-edges)
- **infrastructure/adapters +22 dirs · Getenv** (1 cross-edges)
- **features/encryption · ShredSubject** (1 cross-edges)
- **v1/handlers +6 dirs** (1 cross-edges)
- **infrastructure/adapters +22 dirs · MapDatabaseError** (1 cross-edges)
- **features/multi-tenant-event-isolation · Transition** (1 cross-edges)
- **. +7 dirs · ValidateSagaStepOrdering** (1 cross-edges)
- **. +3 dirs · EvaluateRetryDecision** (1 cross-edges)

## How to Explore

```
analyze(operation:"communities", id:"community-322")
explore(operation:"context", task:"understand infrastructure/adapters +22 dirs · Sprintf", format:"gcx")
```

_`format: "gcx"` returns the [GCX1 compact wire format](../../docs/wire-format.md) — round-trippable, ~27% fewer tokens than JSON. Drop it for JSON output; agents using `@gortex/wire` or the Go `github.com/gortexhq/gcx-go` package decode either._
