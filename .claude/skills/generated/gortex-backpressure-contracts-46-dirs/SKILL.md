---
name: gortex-backpressure-contracts-46-dirs
description: "Work in the backpressure/contracts +46 dirs area — 841 symbols across 55 files (61% cohesion)"
---

# backpressure/contracts +46 dirs

841 symbols | 55 files | 61% cohesion

## When to Use

Use this skill when working on files in:
- ``
- `src/features/audit-trail/domain/rules/audit-trail.rules.go`
- `src/features/backpressure/contracts/backpressure.schema.go`
- `src/features/backpressure/contracts/backpressure.types.go`
- `src/features/backpressure/infrastructure/adapters/backpressure.memory.repository.adapter.go`
- `src/features/backpressure/infrastructure/adapters/backpressure.postgres.repository.adapter.go`
- `src/features/backpressure/tests/backpressure_test.go`
- `src/features/cdc-integration/infrastructure/adapters/kafka_connect_rest.adapter.go`
- `src/features/cdc-integration/infrastructure/adapters/testutil_test.go`
- `src/features/cdc-integration/infrastructure/ports/cdc.repository.port.go`
- `src/features/cdc-integration/tests/cdc_canary_reconciliation_test.go`
- `src/features/consumer-groups/index.go`
- `src/features/consumer-groups/infrastructure/adapters/consumer-groups.memory.repository.adapter.go`
- `src/features/cqrs/infrastructure/adapters/cqrs.postgres.repository.adapter.go`
- `src/features/dead-letter-handling/contracts/dead-letter-handling.types.go`
- `src/features/dead-letter-handling/domain/machines/dead-letter-handling.machine.go`
- `src/features/dead-letter-handling/index.go`
- `src/features/dead-letter-handling/infrastructure/adapters/dead-letter-handling.memory.repository.adapter.go`
- `src/features/dead-letter-handling/infrastructure/adapters/dead-letter-handling.postgres.repository.adapter.go`
- `src/features/dead-letter-handling/infrastructure/ports/dead-letter-handling.repository.port.go`
- `src/features/dead-letter-handling/service/dead-letter-handling.service.go`
- `src/features/domain-event-design/contracts/domain-event-design.types.go`
- `src/features/domain-event-design/infrastructure/adapters/domain-event-design.postgres.repository.adapter.go`
- `src/features/domain-event-design/infrastructure/ports/domain-event-design.repository.port.go`
- `src/features/domain-event-design/tests/domain_event_design_unit_test.go`
- `src/features/event-authorization/contracts/event-authorization.schema.go`
- `src/features/event-authorization/contracts/event-authorization.types.go`
- `src/features/event-authorization/infrastructure/adapters/event-authorization.postgres.repository.adapter.go`
- `src/features/event-authorization/infrastructure/ports/event-authorization.repository.port.go`
- `src/features/event-driven-communication/tests/event_driven_communication_unit_test.go`
- `src/features/event-operations-dashboard/contracts/event-operations-dashboard.schema.go`
- `src/features/event-operations-dashboard/infrastructure/adapters/event-operations-dashboard.postgres.repository.adapter.go`
- `src/features/event-ordering-protection/index.go`
- `src/features/event-ordering-protection/infrastructure/adapters/event-ordering-protection.memory.repository.adapter.go`
- `src/features/event-ordering-protection/infrastructure/adapters/event-ordering-protection.postgres.repository.adapter.go`
- `src/features/event-ordering-protection/service/event-ordering-protection.service.go`
- `src/features/event-versioning/contracts/event-versioning.schema.go`
- `src/features/eventual-consistency-monitoring/service/eventual-consistency-monitoring.service.go`
- `src/features/idempotent-consumers/domain/rules/idempotent-consumers.rules.go`
- `src/features/idempotent-consumers/infrastructure/adapters/idempotent-consumers.memory.repository.adapter.go`
- `src/features/idempotent-consumers/infrastructure/adapters/idempotent-consumers.postgres.repository.adapter.go`
- `src/features/materialized-views/infrastructure/adapters/materialized-views.postgres.repository.adapter.go`
- `src/features/materialized-views/service/materialized-views.service.go`
- `src/features/multi-tenant-event-isolation/service/multi_tenant.service.go`
- `src/features/offset-management/index.go`
- `src/features/offset-management/service/offset-management.service.go`
- `src/features/replay-mechanism/contracts/replay.types.go`
- `src/features/replay-mechanism/infrastructure/adapters/replay.postgres.repository.adapter.go`
- `src/features/retry-topics/infrastructure/adapters/retry-topics.postgres.repository.adapter.go`
- `src/features/schema-evolution/domain/rules/schema-compatibility.rules.go`
- `src/features/transactional-outbox/infrastructure/adapters/transactional-outbox.memory.repository.adapter.go`
- `src/features/transactional-outbox/infrastructure/adapters/transactional-outbox.postgres.repository.adapter.go`
- `src/features/transactional-outbox/infrastructure/ports/transactional-outbox.repository.port.go`
- `src/infra/observability/metrics/metrics.go`
- `src/infra/observability/telemetry.go`

## Key Files

| File | Symbols |
|------|---------|
| `` | delete, rune, WriteFile, NewReplacer, fmt, ... |
| `src/features/audit-trail/domain/rules/audit-trail.rules.go` | err, raw, obj, err, CanonicalizeJSONPayload, ... |
| `src/features/backpressure/contracts/backpressure.schema.go` | input |
| `src/features/backpressure/contracts/backpressure.types.go` | SourceService, HandlerID, ExternalID, ReportRecoveryInput, TenantID, ... |
| `src/features/backpressure/infrastructure/adapters/backpressure.memory.repository.adapter.go` | dependencyID, tenantID, rec, GetBackpressureRecord, key, ... |
| `src/features/backpressure/infrastructure/adapters/backpressure.postgres.repository.adapter.go` | record, returnedID, UpsertBackpressureRecord, updatedAt, audit, ... |
| `src/features/backpressure/tests/backpressure_test.go` | recoveryInput, dependencyID, handlerID, tenantID |
| `src/features/cdc-integration/infrastructure/adapters/kafka_connect_rest.adapter.go` | truncate, n, s |
| `src/features/cdc-integration/infrastructure/adapters/testutil_test.go` | writeFile, c, p |
| `src/features/cdc-integration/infrastructure/ports/cdc.repository.port.go` | CDCRepositoryPort |
| `src/features/cdc-integration/tests/cdc_canary_reconciliation_test.go` | canaryEventID, rec, ok, memoryCDCRepo, connectorName, ... |
| `src/features/consumer-groups/index.go` | tenantID, ctx, groupID, ListMembers |
| `src/features/consumer-groups/infrastructure/adapters/consumer-groups.memory.repository.adapter.go` | rec, exists, rec, GetMember, groupID, ... |
| `src/features/cqrs/infrastructure/adapters/cqrs.postgres.repository.adapter.go` | ctx, span, responsePayload, aggregateID, status, ... |
| `src/features/dead-letter-handling/contracts/dead-letter-handling.types.go` | QuarantineStatus |
| `src/features/dead-letter-handling/domain/machines/dead-letter-handling.machine.go` | current, DeadLetterStateMachine, Transition, target, NewDeadLetterStateMachine |
| `src/features/dead-letter-handling/index.go` | IsKeyParked, svc, limit, Feature, ListQuarantined, ... |
| `src/features/dead-letter-handling/infrastructure/adapters/dead-letter-handling.memory.repository.adapter.go` | parkKey, tenantID, p, consumerGroup, tenantID, ... |
| `src/features/dead-letter-handling/infrastructure/adapters/dead-letter-handling.postgres.repository.adapter.go` | tenantID, tenantID, query, isParked, handlerID, ... |
| `src/features/dead-letter-handling/infrastructure/ports/dead-letter-handling.repository.port.go` | DeadLetterRepositoryPort |
| `src/features/dead-letter-handling/service/dead-letter-handling.service.go` | ClearAttempt, handlerID, err, err, ctx, ... |
| `src/features/domain-event-design/contracts/domain-event-design.types.go` | EventVisibility, PIIClassification, SemanticsClass |
| `src/features/domain-event-design/infrastructure/adapters/domain-event-design.postgres.repository.adapter.go` | tr, ctx, err, visibility, aggID, ... |
| `src/features/domain-event-design/infrastructure/ports/domain-event-design.repository.port.go` | DomainEventRepositoryPort |
| `src/features/domain-event-design/tests/domain_event_design_unit_test.go` | aggType, v, ok, GetAggregateVersion, key, ... |
| `src/features/event-authorization/contracts/event-authorization.schema.go` | publicID, ValidateAuditPublicID |
| `src/features/event-authorization/contracts/event-authorization.types.go` | EventAuthorizationRepository |
| `src/features/event-authorization/infrastructure/adapters/event-authorization.postgres.repository.adapter.go` | SaveAuditLog, state, PostgresEventAuthorizationRepository, count, db, ... |
| `src/features/event-authorization/infrastructure/ports/event-authorization.repository.port.go` | EventAuthorizationRepositoryPort |
| `src/features/event-driven-communication/tests/event_driven_communication_unit_test.go` | instID, GetSagaSteps |
| `src/features/event-operations-dashboard/contracts/event-operations-dashboard.schema.go` | publicID, ValidateItlPublicID |
| `src/features/event-operations-dashboard/infrastructure/adapters/event-operations-dashboard.postgres.repository.adapter.go` | err, h, ctx, SaveHopTelemetry |
| `src/features/event-ordering-protection/index.go` | offset, ListHeldTrackers, limit, group, ctx, ... |
| `src/features/event-ordering-protection/infrastructure/adapters/event-ordering-protection.memory.repository.adapter.go` | GetSequenceTracker, r, aggType, filtered, key, ... |
| `src/features/event-ordering-protection/infrastructure/adapters/event-ordering-protection.postgres.repository.adapter.go` | err, ctx, aggID, group, handler, ... |
| `src/features/event-ordering-protection/service/event-ordering-protection.service.go` | handler, offset, tenantID, limit, group, ... |
| `src/features/event-versioning/contracts/event-versioning.schema.go` | NormalizeString, s |
| `src/features/eventual-consistency-monitoring/service/eventual-consistency-monitoring.service.go` | limit, viewName, viewName, ctx, GetViewWatermarks, ... |
| `src/features/idempotent-consumers/domain/rules/idempotent-consumers.rules.go` | IsContentHashConsistent, newHash, existingHash |
| `src/features/idempotent-consumers/infrastructure/adapters/idempotent-consumers.memory.repository.adapter.go` | aggregateType, mu, tenantID, existing, aggregateID, ... |
| `src/features/idempotent-consumers/infrastructure/adapters/idempotent-consumers.postgres.repository.adapter.go` | aggregateType, err, eventID, offset, db, ... |
| `src/features/materialized-views/infrastructure/adapters/materialized-views.postgres.repository.adapter.go` | pqErr, span, aggID, span, tenantID, ... |
| `src/features/materialized-views/service/materialized-views.service.go` | span, viewName, aggType, ctx, aggID, ... |
| `src/features/multi-tenant-event-isolation/service/multi_tenant.service.go` | DecryptSubjectField, periodKey, tenantID, plaintext, subjectID, ... |
| `src/features/offset-management/index.go` | EvaluateLag, ctx, topic, tenantID, partition, ... |
| `src/features/offset-management/service/offset-management.service.go` | issue, validatePartitionKey, topic, groupID, f, ... |
| `src/features/replay-mechanism/contracts/replay.types.go` | ReplayRunMode, ReplayScope, ReplayState |
| `src/features/replay-mechanism/infrastructure/adapters/replay.postgres.repository.adapter.go` | err, modeStr, span, span, state, ... |
| `src/features/retry-topics/infrastructure/adapters/retry-topics.postgres.repository.adapter.go` | rec, ctx, err, UpdateRetryStatus, row, ... |
| `src/features/schema-evolution/domain/rules/schema-compatibility.rules.go` | err, raw, v, b, canonicalJSON |
| `src/features/transactional-outbox/infrastructure/adapters/transactional-outbox.memory.repository.adapter.go` | GetByID, rec, key, rec, PurgeExpired, ... |
| `src/features/transactional-outbox/infrastructure/adapters/transactional-outbox.postgres.repository.adapter.go` | MarkPublishedByWorker, MarkFailed, idempotencyKey, res, ctx, ... |
| `src/features/transactional-outbox/infrastructure/ports/transactional-outbox.repository.port.go` | OutboxRepositoryPort |
| `src/infra/observability/metrics/metrics.go` | s, header, escapeHelp, name, typ, ... |
| `src/infra/observability/telemetry.go` | level, data, span, tenantID, err, ... |

## Connected Communities

- **v1/handlers +21 dirs** (37 cross-edges)
- **infrastructure/adapters +22 dirs · MapDatabaseError** (16 cross-edges)
- **. +19 dirs** (10 cross-edges)
- **infrastructure/adapters +22 dirs · Sprintf** (10 cross-edges)
- **idempotent-consumers/contracts +36 dirs** (7 cross-edges)
- **multi-tenant-event-isolation/tests +29 dirs** (6 cross-edges)
- **multi-tenant-event-isolation/tests +23 dirs** (6 cross-edges)
- **v1/handlers +10 dirs** (6 cross-edges)
- **testcontainers-go/modules +34 dirs** (4 cross-edges)
- **infrastructure/adapters +6 dirs** (3 cross-edges)
- **distributed-tracing/contracts +36 dirs** (3 cross-edges)
- **. +7 dirs · ValidateSagaStepOrdering** (2 cross-edges)
- **event-versioning/contracts +8 dirs** (2 cross-edges)
- **event-driven-communication/tests +24 dirs** (1 cross-edges)
- **observability/metrics +1 dirs** (1 cross-edges)

## How to Explore

```
analyze(operation:"communities", id:"community-242")
explore(operation:"context", task:"understand backpressure/contracts +46 dirs", format:"gcx")
```

_`format: "gcx"` returns the [GCX1 compact wire format](../../docs/wire-format.md) — round-trippable, ~27% fewer tokens than JSON. Drop it for JSON output; agents using `@gortex/wire` or the Go `github.com/gortexhq/gcx-go` package decode either._
