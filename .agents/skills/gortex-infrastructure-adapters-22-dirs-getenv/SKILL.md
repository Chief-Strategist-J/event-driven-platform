---
name: gortex-infrastructure-adapters-22-dirs-getenv
description: "Work in the infrastructure/adapters +22 dirs · Getenv area — 354 symbols across 25 files (83% cohesion)"
---

# infrastructure/adapters +22 dirs · Getenv

354 symbols | 25 files | 83% cohesion

## When to Use

Use this skill when working on files in:
- ``
- `src/features/backpressure/tests/backpressure_integration_test.go`
- `src/features/cdc-integration/infrastructure/adapters/kafka_connect_rest.adapter.go`
- `src/features/cdc-integration/infrastructure/adapters/kafka_connect_rest.adapter_test.go`
- `src/features/cdc-integration/tests/cdc_integration_test.go`
- `src/features/consumer-groups/tests/consumer_groups_integration_test.go`
- `src/features/dead-letter-handling/tests/dead_letter_handling_real_integration_test.go`
- `src/features/distributed-tracing/tests/distributed_tracing_integration_test.go`
- `src/features/domain-event-design/tests/domain_event_design_integration_test.go`
- `src/features/encryption/tests/encryption_integration_test.go`
- `src/features/event-authorization/tests/event_authorization_integration_test.go`
- `src/features/event-driven-communication/tests/event_driven_communication_integration_test.go`
- `src/features/event-operations-dashboard/tests/event_operations_dashboard_integration_test.go`
- `src/features/event-ordering-protection/tests/event_ordering_protection_integration_test.go`
- `src/features/event-versioning/tests/event_versioning_integration_test.go`
- `src/features/idempotent-consumers/tests/idempotent_consumers_integration_test.go`
- `src/features/materialized-views/tests/materialized_views_integration_test.go`
- `src/features/multi-tenant-event-isolation/tests/tenant_isolation_integration_test.go`
- `src/features/partitioning-strategy/tests/partition_integration_test.go`
- `src/features/retry-topics/tests/retry_policy_integration_test.go`
- `src/features/schema-evolution/tests/schema_evolution_integration_test.go`
- `src/infra/chassis/config.go`
- `src/infra/chassis/runner.go`
- `src/infra/config/config.go`
- `src/infra/config/tests/config_test.go`

## Key Files

| File | Symbols |
|------|---------|
| `` | sql, Getenv, ReadFile, WithTimeout, TrimRight, ... |
| `src/features/backpressure/tests/backpressure_integration_test.go` | t, db, err, dbURL, dbURL, ... |
| `src/features/cdc-integration/infrastructure/adapters/kafka_connect_rest.adapter.go` | NewKafkaConnectRESTAdapter, v, path, def, Host, ... |
| `src/features/cdc-integration/infrastructure/adapters/kafka_connect_rest.adapter_test.go` | TestPasswordFileAndDefaults, err, f, t, cfg |
| `src/features/cdc-integration/tests/cdc_integration_test.go` | pingErr, getCDCTestDB, err, db, dsn, ... |
| `src/features/consumer-groups/tests/consumer_groups_integration_test.go` | dbURL, getTestDatabase, err, db, err, ... |
| `src/features/dead-letter-handling/tests/dead_letter_handling_real_integration_test.go` | cancel, db, dbname, t, user, ... |
| `src/features/distributed-tracing/tests/distributed_tracing_integration_test.go` | getTestDB, dsn, dsn, t, cancel, ... |
| `src/features/domain-event-design/tests/domain_event_design_integration_test.go` | dsn, db, t, err, dsn, ... |
| `src/features/encryption/tests/encryption_integration_test.go` | err, err, dsn, getTestDB, dsn, ... |
| `src/features/event-authorization/tests/event_authorization_integration_test.go` | getAuthTestDB, cancel, dsn, ctx, err, ... |
| `src/features/event-driven-communication/tests/event_driven_communication_integration_test.go` | dsn, db, dsn, ctx, err, ... |
| `src/features/event-operations-dashboard/tests/event_operations_dashboard_integration_test.go` | err, err, dsn, db, getOpsTestDB, ... |
| `src/features/event-ordering-protection/tests/event_ordering_protection_integration_test.go` | getOrderingIntegrationDB, user, port, db, port, ... |
| `src/features/event-versioning/tests/event_versioning_integration_test.go` | TestEventVersioning_Integration_ImmutabilityTriggers, err, t, err, getVersioningIntegrationDB, ... |
| `src/features/idempotent-consumers/tests/idempotent_consumers_integration_test.go` | db, getIdempotentTestDB, t, dbURL, err, ... |
| `src/features/materialized-views/tests/materialized_views_integration_test.go` | dsn, dsn, db, t, getMVTestDB, ... |
| `src/features/multi-tenant-event-isolation/tests/tenant_isolation_integration_test.go` | pingErr, err, getTenantTestDB, db, t, ... |
| `src/features/partitioning-strategy/tests/partition_integration_test.go` | cancel, db, err, dsn, ctx, ... |
| `src/features/retry-topics/tests/retry_policy_integration_test.go` | getRetryIntegrationDB, pass, port, err, err, ... |
| `src/features/schema-evolution/tests/schema_evolution_integration_test.go` | cancel, dsn, err, db, dsn, ... |
| `src/infra/chassis/config.go` | LoadPlatformConfig, data, registryURL, dbURL, MaxOpenConns, ... |
| `src/infra/chassis/runner.go` | AdminAddr, DefaultConfig, adminPort, Config, publicPort, ... |
| `src/infra/config/config.go` | brokers, brokers, Telemetry, KafkaBrokers, bindAddr, ... |
| `src/infra/config/tests/config_test.go` | cfg, err, TestLoadConfig_DefaultFallback, t |

## Connected Communities

- **testcontainers-go/modules +34 dirs** (14 cross-edges)
- **infrastructure/adapters +22 dirs · Sprintf** (9 cross-edges)
- **multi-tenant-event-isolation/tests +23 dirs** (5 cross-edges)
- **backpressure/contracts +46 dirs** (4 cross-edges)
- **idempotent-consumers/contracts +36 dirs** (3 cross-edges)
- **multi-tenant-event-isolation/tests +29 dirs** (3 cross-edges)
- **shared/utils +11 dirs** (1 cross-edges)
- **v1/handlers +21 dirs** (1 cross-edges)
- **. +3 dirs · RunMigrations** (1 cross-edges)

## How to Explore

```
analyze(operation:"communities", id:"community-325")
explore(operation:"context", task:"understand infrastructure/adapters +22 dirs · Getenv", format:"gcx")
```

_`format: "gcx"` returns the [GCX1 compact wire format](../../docs/wire-format.md) — round-trippable, ~27% fewer tokens than JSON. Drop it for JSON output; agents using `@gortex/wire` or the Go `github.com/gortexhq/gcx-go` package decode either._
