---
name: gortex-testcontainers-go-modules-34-dirs
description: "Work in the testcontainers-go/modules +34 dirs area — 379 symbols across 39 files (69% cohesion)"
---

# testcontainers-go/modules +34 dirs

379 symbols | 39 files | 69% cohesion

## When to Use

Use this skill when working on files in:
- ``
- `deploy/tests/integration/containers_test.go`
- `external-call::dep:github.com/testcontainers/testcontainers-go/modules/kafka`
- `external-call::dep:github.com/testcontainers/testcontainers-go/modules/postgres`
- `external-call::dep:github.com/testcontainers/testcontainers-go/wait`
- `external-call::dep:go.opentelemetry.io/otel`
- `external-call::dep:go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc`
- `external-call::dep:go.opentelemetry.io/otel/sdk/resource`
- `external-call::dep:go.opentelemetry.io/otel/sdk/trace`
- `external-call::dep:go.opentelemetry.io/otel/sdk/trace/tracetest`
- `src/features/backpressure/tests/backpressure_integration_test.go`
- `src/features/encryption/index.go`
- `src/features/encryption/infrastructure/adapters/encryption.postgres.repository.adapter.go`
- `src/features/encryption/tests/encryption_integration_test.go`
- `src/features/event-authorization/service/event-authorization.service.go`
- `src/features/event-authorization/tests/event_authorization_integration_test.go`
- `src/features/event-operations-dashboard/service/event-operations-dashboard.service.go`
- `src/features/event-operations-dashboard/tests/event_operations_dashboard_integration_test.go`
- `src/features/eventual-consistency-monitoring/contracts/eventual-consistency-monitoring.types.go`
- `src/features/eventual-consistency-monitoring/service/eventual-consistency-monitoring.service.go`
- `src/features/eventual-consistency-monitoring/tests/eventual_consistency_monitoring_integration_test.go`
- `src/features/idempotent-consumers/contracts/idempotent-consumers.types.go`
- `src/features/idempotent-consumers/domain/machines/idempotent-consumers.machine.go`
- `src/features/idempotent-consumers/domain/rules/idempotent-consumers.rules.go`
- `src/features/idempotent-consumers/index.go`
- `src/features/idempotent-consumers/infrastructure/adapters/idempotent-consumers.memory.repository.adapter.go`
- `src/features/idempotent-consumers/infrastructure/adapters/idempotent-consumers.postgres.repository.adapter.go`
- `src/features/idempotent-consumers/infrastructure/ports/idempotent-consumers.repository.port.go`
- `src/features/idempotent-consumers/service/idempotent-consumers.service.go`
- `src/features/idempotent-consumers/tests/idempotent_consumers_integration_test.go`
- `src/features/idempotent-consumers/tests/idempotent_consumers_rules_test.go`
- `src/features/materialized-views/index.go`
- `src/features/materialized-views/infrastructure/adapters/materialized-views.postgres.repository.adapter.go`
- `src/features/materialized-views/service/materialized-views.service.go`
- `src/features/materialized-views/tests/materialized_views_integration_test.go`
- `src/features/partitioning-strategy/tests/partition_integration_test.go`
- `src/features/replay-mechanism/tests/replay_integration_test.go`
- `src/features/transactional-outbox/tests/transactional_outbox_integration_test.go`
- `src/infra/observability/telemetry.go`

## Key Files

| File | Symbols |
|------|---------|
| `` | Background |
| `deploy/tests/integration/containers_test.go` | t, ctx, closure@46, closure@32, kafkaContainer, ... |
| `external-call::dep:github.com/testcontainers/testcontainers-go/modules/kafka` | github.com/testcontainers/testcontainers-go/modules/kafka |
| `external-call::dep:github.com/testcontainers/testcontainers-go/modules/postgres` | github.com/testcontainers/testcontainers-go/modules/postgres |
| `external-call::dep:github.com/testcontainers/testcontainers-go/wait` | github.com/testcontainers/testcontainers-go/wait |
| `external-call::dep:go.opentelemetry.io/otel` | go.opentelemetry.io/otel |
| `external-call::dep:go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc` | go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc |
| `external-call::dep:go.opentelemetry.io/otel/sdk/resource` | go.opentelemetry.io/otel/sdk/resource |
| `external-call::dep:go.opentelemetry.io/otel/sdk/trace` | go.opentelemetry.io/otel/sdk/trace |
| `external-call::dep:go.opentelemetry.io/otel/sdk/trace/tracetest` | go.opentelemetry.io/otel/sdk/trace/tracetest |
| `src/features/backpressure/tests/backpressure_integration_test.go` | t, ctx, svc, closure@355, repo, ... |
| `src/features/encryption/index.go` | EncryptionRepositoryPort, db, NewPostgresEncryptionRepositoryAdapter |
| `src/features/encryption/infrastructure/adapters/encryption.postgres.repository.adapter.go` | NewPostgresEncryptionRepositoryAdapter, NewPostgresEncryptionRepository, db, db |
| `src/features/encryption/tests/encryption_integration_test.go` | err, db, s, TestEncryption_TracingCompliance, tenantID, ... |
| `src/features/event-authorization/service/event-authorization.service.go` | repo, NewEventAuthorizationService |
| `src/features/event-authorization/tests/event_authorization_integration_test.go` | tp, TestEventAuthorization_TracingCompliance, tenantID, t, hasEvalSpan, ... |
| `src/features/event-operations-dashboard/service/event-operations-dashboard.service.go` | repo, repo, NewEventOperationsDashboardService, EventOperationsDashboardService, tracer |
| `src/features/event-operations-dashboard/tests/event_operations_dashboard_integration_test.go` | hasReportSpan, t, repo, spans, ctx, ... |
| `src/features/eventual-consistency-monitoring/contracts/eventual-consistency-monitoring.types.go` | StreamName, ExternalID, ViewName, PartitionID, CorrelationID, ... |
| `src/features/eventual-consistency-monitoring/service/eventual-consistency-monitoring.service.go` | pubID, ObserveWatermark, span, norm, record, ... |
| `src/features/eventual-consistency-monitoring/tests/eventual_consistency_monitoring_integration_test.go` | svc, dsn, closure@196, exporter, tp, ... |
| `src/features/idempotent-consumers/contracts/idempotent-consumers.types.go` | EventID, AggregateType, EventID, LastEventID, EventType, ... |
| `src/features/idempotent-consumers/domain/machines/idempotent-consumers.machine.go` | action, currentState, ConsumerStateMachine, event, DecideAction, ... |
| `src/features/idempotent-consumers/domain/rules/idempotent-consumers.rules.go` | semanticClass, incomingVersion, EvaluateVersionRule, currentVersion |
| `src/features/idempotent-consumers/index.go` | NewService, NewMemoryRepositoryAdapter, repo, ConsumerService |
| `src/features/idempotent-consumers/infrastructure/adapters/idempotent-consumers.memory.repository.adapter.go` | NewMemoryConsumerRepositoryAdapter |
| `src/features/idempotent-consumers/infrastructure/adapters/idempotent-consumers.postgres.repository.adapter.go` | NewPostgresConsumerRepositoryAdapter, db |
| `src/features/idempotent-consumers/infrastructure/ports/idempotent-consumers.repository.port.go` | ConsumerRepositoryPort |
| `src/features/idempotent-consumers/service/idempotent-consumers.service.go` | err, ConsumeEvent, inboxID, inserted, err, ... |
| `src/features/idempotent-consumers/tests/idempotent_consumers_integration_test.go` | input, repo, svc, exporter, repo, ... |
| `src/features/idempotent-consumers/tests/idempotent_consumers_rules_test.go` | repo, eventV1, TestIdempotentConsumer_DifferentHandlersProcessSameEventID, ctx, resSubsequent, ... |
| `src/features/materialized-views/index.go` | NewViewService, NewPostgresViewRepositoryAdapter, db, repo, ViewService, ... |
| `src/features/materialized-views/infrastructure/adapters/materialized-views.postgres.repository.adapter.go` | NewPostgresViewRepositoryAdapter, db |
| `src/features/materialized-views/service/materialized-views.service.go` | NewViewService, repo |
| `src/features/materialized-views/tests/materialized_views_integration_test.go` | closure@236, ctx, adapter, TestMaterializedViews_TracingCompliance, exporter, ... |
| `src/features/partitioning-strategy/tests/partition_integration_test.go` | closure@245, hasher, svc, tp, TestPartitioning_TracingCompliance, ... |
| `src/features/replay-mechanism/tests/replay_integration_test.go` | exporter, repo, closure@346, t, svc, ... |
| `src/features/transactional-outbox/tests/transactional_outbox_integration_test.go` | closure@283, t, svc, repo, tp, ... |
| `src/infra/observability/telemetry.go` | ctx, collectorEndpoint, err, collectorEndpoint, serviceName, ... |

## Connected Communities

- **eventual-consistency-monitoring/tests +49 dirs** (15 cross-edges)
- **idempotent-consumers/contracts +36 dirs** (14 cross-edges)
- **v1/handlers +21 dirs** (14 cross-edges)
- **event-driven-communication/tests +24 dirs** (12 cross-edges)
- **distributed-tracing/contracts +36 dirs** (10 cross-edges)
- **infrastructure/adapters +22 dirs · Getenv** (10 cross-edges)
- **multi-tenant-event-isolation/tests +23 dirs** (9 cross-edges)
- **infrastructure/adapters +22 dirs · Sprintf** (7 cross-edges)
- **. +19 dirs** (4 cross-edges)
- **backpressure/contracts +46 dirs** (4 cross-edges)
- **shared/utils +11 dirs** (4 cross-edges)
- **v1/handlers +10 dirs** (3 cross-edges)
- **features/partitioning-strategy · NewService** (3 cross-edges)
- **multi-tenant-event-isolation/tests +29 dirs** (1 cross-edges)
- **features/encryption · KEKRecord** (1 cross-edges)
- **event-versioning/tests +4 dirs** (1 cross-edges)
- **v1/handlers +2 dirs · RegisterEventAuthorizationRoutes** (1 cross-edges)
- **v1/handlers +5 dirs · TestDefaultMetricsAndMiddleware** (1 cross-edges)
- **v1/handlers +5 dirs · TestBackpressure_Integration_Co…** (1 cross-edges)
- **v1/handlers +2 dirs · RegisterEventOperationsDashboar…** (1 cross-edges)

## How to Explore

```
analyze(operation:"communities", id:"community-304")
explore(operation:"context", task:"understand testcontainers-go/modules +34 dirs", format:"gcx")
```

_`format: "gcx"` returns the [GCX1 compact wire format](../../docs/wire-format.md) — round-trippable, ~27% fewer tokens than JSON. Drop it for JSON output; agents using `@gortex/wire` or the Go `github.com/gortexhq/gcx-go` package decode either._
