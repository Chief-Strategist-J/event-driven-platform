---
name: gortex-multi-tenant-event-isolation-tests-23-dirs
description: "Work in the multi-tenant-event-isolation/tests +23 dirs area — 392 symbols across 27 files (71% cohesion)"
---

# multi-tenant-event-isolation/tests +23 dirs

392 symbols | 27 files | 71% cohesion

## When to Use

Use this skill when working on files in:
- ``
- `messaging/engine/producers/producer.go`
- `src/features/backpressure/contracts/backpressure.types.go`
- `src/features/backpressure/domain/machines/backpressure.machine.go`
- `src/features/backpressure/infrastructure/adapters/backpressure.postgres.repository.adapter.go`
- `src/features/cdc-integration/domain/rules/cdc.rules.go`
- `src/features/cdc-integration/tests/cdc_rules_test.go`
- `src/features/event-driven-communication/contracts/event-driven-communication.schema.go`
- `src/features/event-driven-communication/service/event-driven-communication.service.go`
- `src/features/event-driven-communication/tests/event_driven_communication_unit_test.go`
- `src/features/event-ordering-protection/contracts/event-ordering-protection.types.go`
- `src/features/event-ordering-protection/service/event-ordering-protection.service.go`
- `src/features/event-schema-registry/infrastructure/adapters/event-schema-registry.apicurio.adapter.go`
- `src/features/event-versioning/contracts/event-versioning.types.go`
- `src/features/event-versioning/domain/machines/event-versioning.machine.go`
- `src/features/event-versioning/index.go`
- `src/features/event-versioning/service/event-versioning.service.go`
- `src/features/event-versioning/tests/event_versioning_service_test.go`
- `src/features/multi-tenant-event-isolation/domain/rules/tenant.rules.go`
- `src/features/multi-tenant-event-isolation/tests/tenant_concurrency_interleaving_test.go`
- `src/features/multi-tenant-event-isolation/tests/tenant_rules_test.go`
- `src/features/transactional-outbox/service/outbox.service.go`
- `src/features/transactional-outbox/tests/outbox_headers_conflict_test.go`
- `src/features/transactional-outbox/tests/outbox_rules_test.go`
- `src/infra/config/config.go`
- `src/shared/utils/time.utils.go`
- `src/shared/utils/utils_test.go`

## Key Files

| File | Symbols |
|------|---------|
| `` | ReadAll, Errorf, NewTicker, EqualFold, NewRequestWithContext |
| `messaging/engine/producers/producer.go` | NewMemoryProducerAdapter |
| `src/features/backpressure/contracts/backpressure.types.go` | BackpressureState, PauseReason |
| `src/features/backpressure/domain/machines/backpressure.machine.go` | IsTerminal, state |
| `src/features/backpressure/infrastructure/adapters/backpressure.postgres.repository.adapter.go` | pauseReasonStr, ctx, tenantID, ctx, BackpressurePostgresRepositoryAdapter, ... |
| `src/features/cdc-integration/domain/rules/cdc.rules.go` | ValidateConnectorConfiguration, input |
| `src/features/cdc-integration/tests/cdc_rules_test.go` | TestCDCRules_ValidateConnectorConfiguration, closure@11, closure@41, closure@28, t |
| `src/features/event-driven-communication/contracts/event-driven-communication.schema.go` | CommandID, ReplyToTopic, Status, TargetTopic, CommandName, ... |
| `src/features/event-driven-communication/service/event-driven-communication.service.go` | err, err, cmdPayload, corrUUID, externalID, ... |
| `src/features/event-driven-communication/tests/event_driven_communication_unit_test.go` | err, err, repo, res, svc, ... |
| `src/features/event-ordering-protection/contracts/event-ordering-protection.types.go` | DrainHeldEventsResult, NewVersion, RemainingHeld, IsUnheld, EventsDrained |
| `src/features/event-ordering-protection/service/event-ordering-protection.service.go` | eventsDrained, currentVersion, err, err, currentHash, ... |
| `src/features/event-schema-registry/infrastructure/adapters/event-schema-registry.apicurio.adapter.go` | artifactID, contentBytes, group, resp, resp, ... |
| `src/features/event-versioning/contracts/event-versioning.types.go` | FromVersion, ExternalID, UpcastResult, TenantID, SourceService, ... |
| `src/features/event-versioning/domain/machines/event-versioning.machine.go` | err, currentVersion, outBytes, stepsApplied, err, ... |
| `src/features/event-versioning/index.go` | repo, EventVersioningRepositoryPort, EventVersioningService, engine, NewEventVersioningService |
| `src/features/event-versioning/service/event-versioning.service.go` | ctx, err, engine, EventVersioningService, prevVersion, ... |
| `src/features/event-versioning/tests/event_versioning_service_test.go` | TestEventVersioningService_BuiltInIdentityUpcaster, ctx, parsed, err, closure@31, ... |
| `src/features/multi-tenant-event-isolation/domain/rules/tenant.rules.go` | allowed, currentRegion, ValidateResidency, target, allowedRegions |
| `src/features/multi-tenant-event-isolation/tests/tenant_concurrency_interleaving_test.go` | t, errCh, err, TestTenantConcurrency_InterleavedLanesZeroBleed, closure@22, ... |
| `src/features/multi-tenant-event-isolation/tests/tenant_rules_test.go` | TestTenantRules_ValidateResidency, allowed, closure@61, t, closure@54 |
| `src/features/transactional-outbox/service/outbox.service.go` | err, batchSize, batchSize, StartPollerDaemon, RelayBatch, ... |
| `src/features/transactional-outbox/tests/outbox_headers_conflict_test.go` | externalID, err, corrID, TestOutboxRelayCarriesHeaders, h, ... |
| `src/features/transactional-outbox/tests/outbox_rules_test.go` | producer, t, err, t, svc, ... |
| `src/infra/config/config.go` | cfg, validateConfig |
| `src/shared/utils/time.utils.go` | NowUTC |
| `src/shared/utils/utils_test.go` | now, TestNowUTCAndFormat, t, formatted |

## Connected Communities

- **v1/handlers +21 dirs** (19 cross-edges)
- **distributed-tracing/contracts +36 dirs** (16 cross-edges)
- **multi-tenant-event-isolation/tests +29 dirs** (16 cross-edges)
- **shared/utils +11 dirs** (12 cross-edges)
- **idempotent-consumers/contracts +36 dirs** (9 cross-edges)
- **infrastructure/adapters +22 dirs · Sprintf** (9 cross-edges)
- **testcontainers-go/modules +34 dirs** (9 cross-edges)
- **event-driven-communication/tests +24 dirs** (8 cross-edges)
- **event-versioning/tests +4 dirs** (8 cross-edges)
- **backpressure/contracts +46 dirs** (7 cross-edges)
- **eventual-consistency-monitoring/tests +49 dirs** (4 cross-edges)
- **event-versioning/contracts +8 dirs** (3 cross-edges)
- **infrastructure/adapters +6 dirs** (1 cross-edges)
- **. +7 dirs · EncryptField** (1 cross-edges)
- **infra/chassis +1 dirs** (1 cross-edges)
- **infrastructure/adapters +22 dirs · MapDatabaseError** (1 cross-edges)
- **. +3 dirs · EvaluateRetryDecision** (1 cross-edges)
- **. +19 dirs** (1 cross-edges)
- **engine/producers · PublishRecord** (1 cross-edges)
- **features/transactional-outbox · TestOutboxStatusTransitions** (1 cross-edges)
- **v1/handlers +10 dirs** (1 cross-edges)

## How to Explore

```
analyze(operation:"communities", id:"community-321")
explore(operation:"context", task:"understand multi-tenant-event-isolation/tests +23 dirs", format:"gcx")
```

_`format: "gcx"` returns the [GCX1 compact wire format](../../docs/wire-format.md) — round-trippable, ~27% fewer tokens than JSON. Drop it for JSON output; agents using `@gortex/wire` or the Go `github.com/gortexhq/gcx-go` package decode either._
