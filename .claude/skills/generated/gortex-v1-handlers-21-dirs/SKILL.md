---
name: gortex-v1-handlers-21-dirs
description: "Work in the v1/handlers +21 dirs area — 2082 symbols across 48 files (80% cohesion)"
---

# v1/handlers +21 dirs

2082 symbols | 48 files | 80% cohesion

## When to Use

Use this skill when working on files in:
- ``
- `external-call::dep:go.opentelemetry.io/otel/attribute`
- `external-call::dep:go.opentelemetry.io/otel/trace`
- `src/api/rest/v1/handlers/audit-trail.handler.go`
- `src/api/rest/v1/handlers/backpressure.handler.go`
- `src/api/rest/v1/handlers/cdc.handler.go`
- `src/api/rest/v1/handlers/consumer-groups.handler.go`
- `src/api/rest/v1/handlers/dead-letter-handling.handler.go`
- `src/api/rest/v1/handlers/distributed-tracing.handler.go`
- `src/api/rest/v1/handlers/domain-event-design.handler.go`
- `src/api/rest/v1/handlers/encryption.handler.go`
- `src/api/rest/v1/handlers/event-authorization.handler.go`
- `src/api/rest/v1/handlers/event-driven-communication.handler.go`
- `src/api/rest/v1/handlers/event-operations-dashboard.handler.go`
- `src/api/rest/v1/handlers/event-ordering-protection.handler.go`
- `src/api/rest/v1/handlers/event-schema-registry.handler.go`
- `src/api/rest/v1/handlers/event-versioning.handler.go`
- `src/api/rest/v1/handlers/idempotent-consumers.handler.go`
- `src/api/rest/v1/handlers/materialized-views.handler.go`
- `src/api/rest/v1/handlers/multi_tenant.handler.go`
- `src/api/rest/v1/handlers/offset-management.handler.go`
- `src/api/rest/v1/handlers/partitioning.handler.go`
- `src/api/rest/v1/handlers/replay.handler.go`
- `src/api/rest/v1/handlers/retry-topics.handler.go`
- `src/api/rest/v1/handlers/transactional-outbox.handler.go`
- `src/api/rest/v1/routers/consumer-groups.router.go`
- `src/api/rest/v1/routers/event-driven-communication.router.go`
- `src/api/rest/v1/routers/materialized-views.router.go`
- `src/api/rest/v1/routers/partitioning.router.go`
- `src/api/rest/v1/routers/replay.router.go`
- `src/features/backpressure/service/backpressure.service.go`
- `src/features/backpressure/tests/backpressure_test.go`
- `src/features/cdc-integration/tests/cdc_canary_reconciliation_test.go`
- `src/features/consumer-groups/service/consumer-groups.service.go`
- `src/features/consumer-groups/tests/consumer_groups_integration_test.go`
- `src/features/dead-letter-handling/infrastructure/adapters/dead-letter-handling.memory.repository.adapter.go`
- `src/features/event-operations-dashboard/service/event-operations-dashboard.service.go`
- `src/features/event-schema-registry/service/event-schema-registry.service.go`
- `src/features/materialized-views/tests/materialized_views_query_unit_test.go`
- `src/features/offset-management/service/offset-management.service.go`
- `src/features/partitioning-strategy/service/partitioning.service.go`
- `src/features/replay-mechanism/domain/rules/replay.rules.go`
- `src/features/replay-mechanism/service/replay.service.go`
- `src/features/retry-topics/service/retry-topics.service.go`
- `src/infra/observability/metrics/metrics.go`
- `src/infra/observability/telemetry.go`
- `src/shared/types/envelope.types.go`
- `src/shared/utils/time.utils.go`

## Key Files

| File | Symbols |
|------|---------|
| `` | NewEncoder, int, ParseFloat, any, Now, ... |
| `external-call::dep:go.opentelemetry.io/otel/attribute` | go.opentelemetry.io/otel/attribute |
| `external-call::dep:go.opentelemetry.io/otel/trace` | go.opentelemetry.io/otel/trace |
| `src/api/rest/v1/handlers/audit-trail.handler.go` | causationID, corrID, span, reqID, r, ... |
| `src/api/rest/v1/handlers/backpressure.handler.go` | reqID, r, corrID, newUUID, newUUID, ... |
| `src/api/rest/v1/handlers/cdc.handler.go` | connName, reqID, start, corrID, span, ... |
| `src/api/rest/v1/handlers/consumer-groups.handler.go` | err, members, corrID, start, span, ... |
| `src/api/rest/v1/handlers/dead-letter-handling.handler.go` | status, corrID, w, input, reqID, ... |
| `src/api/rest/v1/handlers/distributed-tracing.handler.go` | HandleInjectTraceContext, DistributedTracingHandler, cmd, corrID, corrID, ... |
| `src/api/rest/v1/handlers/domain-event-design.handler.go` | start, start, corrID, w, corrID, ... |
| `src/api/rest/v1/handlers/encryption.handler.go` | corrID, status, causationID, err, data, ... |
| `src/api/rest/v1/handlers/event-authorization.handler.go` | data, status, reqID, corrID, start, ... |
| `src/api/rest/v1/handlers/event-driven-communication.handler.go` | w, corrID, err, reqID, newUUID, ... |
| `src/api/rest/v1/handlers/event-operations-dashboard.handler.go` | corrID, resp, writeResponse, causationID, status, ... |
| `src/api/rest/v1/handlers/event-ordering-protection.handler.go` | result, causationID, reqID, msg, reqID, ... |
| `src/api/rest/v1/handlers/event-schema-registry.handler.go` | w, newUUID, decoder, code, err, ... |
| `src/api/rest/v1/handlers/event-versioning.handler.go` | causationID, decoder, start, EventVersioningHandler, err, ... |
| `src/api/rest/v1/handlers/idempotent-consumers.handler.go` | statusCode, statusCode, start, writeError, newUUID, ... |
| `src/api/rest/v1/handlers/materialized-views.handler.go` | corrID, err, record, r, NewMaterializedViewsHandler, ... |
| `src/api/rest/v1/handlers/multi_tenant.handler.go` | corrID, r, corrID, causationID, ctx, ... |
| `src/api/rest/v1/handlers/offset-management.handler.go` | corrID, corrID, reqID, span, err, ... |
| `src/api/rest/v1/handlers/partitioning.handler.go` | canonical, corrID, reqID, corrID, resp, ... |
| `src/api/rest/v1/handlers/replay.handler.go` | tenantID, err, r, start, w, ... |
| `src/api/rest/v1/handlers/retry-topics.handler.go` | corrID, causationID, result, status, code, ... |
| `src/api/rest/v1/handlers/transactional-outbox.handler.go` | resp, CreateOutboxRecord, corrID, newUUID, resp, ... |
| `src/api/rest/v1/routers/consumer-groups.router.go` | RegisterRoutes, mux |
| `src/api/rest/v1/routers/event-driven-communication.router.go` | svc, mux, RegisterEventCommunicationRoutes, h, db |
| `src/api/rest/v1/routers/materialized-views.router.go` | h, mux, db, RegisterMaterializedViewsRoutes, svc |
| `src/api/rest/v1/routers/partitioning.router.go` | db, mux, RegisterPartitioningRoutes, svc, h |
| `src/api/rest/v1/routers/replay.router.go` | feat, repo, h, RegisterReplayRoutes, mux |
| `src/features/backpressure/service/backpressure.service.go` | GetState, ctx, auditID, transErr, nextState, ... |
| `src/features/backpressure/tests/backpressure_test.go` | TestServiceRecovery_FullLifecycle, confirmed, satInput, ctx, signal, ... |
| `src/features/cdc-integration/tests/cdc_canary_reconciliation_test.go` | RecordCanarySent, input |
| `src/features/consumer-groups/service/consumer-groups.service.go` | corrID, SyncRebalance, assignedJSON, input, strategy, ... |
| `src/features/consumer-groups/tests/consumer_groups_integration_test.go` | tenantID, adapter, err, memberRec, assigned, ... |
| `src/features/dead-letter-handling/infrastructure/adapters/dead-letter-handling.memory.repository.adapter.go` | key, exists, existing, attempt, RecordAttempt |
| `src/features/event-operations-dashboard/service/event-operations-dashboard.service.go` | ReportHopTelemetry, err, err, record, ctx, ... |
| `src/features/event-schema-registry/service/event-schema-registry.service.go` | ctx, GetSchema, err, schema, tenantID, ... |
| `src/features/materialized-views/tests/materialized_views_query_unit_test.go` | svc, appErr, err, t, TestQueryViewUnknownViewIsNotFound, ... |
| `src/features/offset-management/service/offset-management.service.go` | ctx, currentOffset, groupID, action, err, ... |
| `src/features/partitioning-strategy/service/partitioning.service.go` | keyBytes, in, GetMigrationRunbook, repo, in, ... |
| `src/features/replay-mechanism/domain/rules/replay.rules.go` | CanAdvanceOffset, state |
| `src/features/replay-mechanism/service/replay.service.go` | auditID, err, input, span, CompleteCutover, ... |
| `src/features/retry-topics/service/retry-topics.service.go` | span, id, corrID, err, ctx, ... |
| `src/infra/observability/metrics/metrics.go` | v, Set |
| `src/infra/observability/telemetry.go` | RecordError, LogError, message, ctx, LogInfo, ... |
| `src/shared/types/envelope.types.go` | Meta, ExecutionTimeMs, Error, ResponseMeta, Success, ... |
| `src/shared/utils/time.utils.go` | t, FormatRFC3339UTC |

## Entry Points

- `src/api/rest/v1/handlers/backpressure.handler.go::BackpressureHandler.HandleReportSaturation`
- `src/api/rest/v1/handlers/offset-management.handler.go::OffsetManagementHandler.HandleCommitOffset`
- `src/api/rest/v1/handlers/backpressure.handler.go::BackpressureHandler.HandleReportRecovery`
- `src/api/rest/v1/handlers/offset-management.handler.go::OffsetManagementHandler.HandleFastForwardOffset`
- `src/api/rest/v1/handlers/offset-management.handler.go::OffsetManagementHandler.HandleRewindOffset`

## Connected Communities

- **. +19 dirs** (109 cross-edges)
- **shared/utils +11 dirs** (93 cross-edges)
- **backpressure/contracts +46 dirs** (51 cross-edges)
- **event-driven-communication/tests +24 dirs** (23 cross-edges)
- **multi-tenant-event-isolation/tests +29 dirs** (23 cross-edges)
- **v1/handlers +10 dirs** (22 cross-edges)
- **infrastructure/adapters +22 dirs · Sprintf** (21 cross-edges)
- **idempotent-consumers/contracts +36 dirs** (15 cross-edges)
- **multi-tenant-event-isolation/tests +23 dirs** (10 cross-edges)
- **testcontainers-go/modules +34 dirs** (7 cross-edges)
- **distributed-tracing/contracts +36 dirs** (6 cross-edges)
- **eventual-consistency-monitoring/tests +49 dirs** (6 cross-edges)
- **v1/handlers · HandleBuildEnvelope** (4 cross-edges)
- **rest/v1 · writeError** (4 cross-edges)
- **features/replay-mechanism · TestMachineTransition_Lifecycle** (4 cross-edges)
- **v1/handlers +5 dirs · TestDefaultMetricsAndMiddleware** (3 cross-edges)
- **v1/handlers · HandleDispatchSignal** (3 cross-edges)
- **v1/handlers +2 dirs · ListHeld** (3 cross-edges)
- **features/backpressure · TransitionTo** (3 cross-edges)
- **rest/v1 · HandleRegisterTenant** (2 cross-edges)
- **features/partitioning-strategy · MigrationRunbookRecord** (2 cross-edges)
- **features/offset-management** (2 cross-edges)
- **rest/v1 · HandleDecryptField** (2 cross-edges)
- **features/backpressure · SaturationSignal** (2 cross-edges)
- **features/consumer-groups · NewConsumerGroupsFeatureWithMem…** (1 cross-edges)
- **features/dead-letter-handling · RedriveEvent** (1 cross-edges)
- **features/audit-trail · CreateCheckpoint** (1 cross-edges)
- **features/partitioning-strategy · NewService** (1 cross-edges)
- **. +1 dirs · Add** (1 cross-edges)
- **event-versioning/tests +4 dirs** (1 cross-edges)
- **features/audit-trail · IngestAuditRecord** (1 cross-edges)
- **. +4 dirs** (1 cross-edges)
- **shared/middleware +1 dirs** (1 cross-edges)
- **features/distributed-tracing · Evaluate** (1 cross-edges)
- **retry-topics/contracts +4 dirs** (1 cross-edges)
- **features/consumer-groups · TestConsumerGroupsEngine** (1 cross-edges)
- **features/partitioning-strategy · TopicTopology** (1 cross-edges)
- **features/consumer-groups · RebalanceLogRecord** (1 cross-edges)
- **retry-topics/contracts** (1 cross-edges)
- **consumer-groups/contracts · RebalanceSyncInput** (1 cross-edges)
- **features/backpressure · EvaluateSaturation** (1 cross-edges)
- **features/event-ordering-protection · EvaluateAndApply** (1 cross-edges)
- **features/retry-topics · TestRetryPolicy_Tier0_StateMach…** (1 cross-edges)
- **features/consumer-groups · NewConsumerGroupsFeatureWithPos…** (1 cross-edges)
- **features/event-driven-communication · TriggerCompensation** (1 cross-edges)
- **features/replay-mechanism · ValidateOffsetAdvance** (1 cross-edges)
- **features/partitioning-strategy · FormatAggregateKey** (1 cross-edges)
- **consumer-groups/contracts · HeartbeatInput** (1 cross-edges)
- **features/domain-event-design · TestCausalDepthValidation** (1 cross-edges)
- **backpressure/contracts +6 dirs** (1 cross-edges)
- **infrastructure/adapters +22 dirs · Getenv** (1 cross-edges)

## How to Explore

```
analyze(operation:"communities", id:"community-271")
explore(operation:"context", task:"understand v1/handlers +21 dirs", format:"gcx")
relations(operation:"usages", target:{symbol:"src/api/rest/v1/handlers/backpressure.handler.go::BackpressureHandler.HandleReportSaturation"}, format:"gcx")
```

_`format: "gcx"` returns the [GCX1 compact wire format](../../docs/wire-format.md) — round-trippable, ~27% fewer tokens than JSON. Drop it for JSON output; agents using `@gortex/wire` or the Go `github.com/gortexhq/gcx-go` package decode either._
