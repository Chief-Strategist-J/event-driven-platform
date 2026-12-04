---
name: gortex-idempotent-consumers-contracts-36-dirs
description: "Work in the idempotent-consumers/contracts +36 dirs area — 437 symbols across 42 files (70% cohesion)"
---

# idempotent-consumers/contracts +36 dirs

437 symbols | 42 files | 70% cohesion

## When to Use

Use this skill when working on files in:
- ``
- `messaging/engine/client/envelope_validator.go`
- `messaging/engine/producers/kafka/kafka_producer_adapter.go`
- `src/features/audit-trail/contracts/audit-trail.types.go`
- `src/features/audit-trail/domain/rules/audit-trail.rules.go`
- `src/features/audit-trail/service/audit-trail.service.go`
- `src/features/audit-trail/tests/audit_trail_unit_test.go`
- `src/features/backpressure/infrastructure/adapters/backpressure.memory.repository.adapter.go`
- `src/features/consumer-groups/infrastructure/adapters/consumer-groups.memory.repository.adapter.go`
- `src/features/dead-letter-handling/contracts/dead-letter-handling.schema.go`
- `src/features/dead-letter-handling/infrastructure/adapters/dead-letter-handling.memory.repository.adapter.go`
- `src/features/dead-letter-handling/tests/dead_letter_handling_validation_test.go`
- `src/features/event-driven-communication/tests/event_driven_communication_unit_test.go`
- `src/features/event-ordering-protection/infrastructure/adapters/event-ordering-protection.memory.repository.adapter.go`
- `src/features/event-versioning/infrastructure/adapters/event-versioning.memory.repository.adapter.go`
- `src/features/eventual-consistency-monitoring/tests/eventual_consistency_monitoring_service_test.go`
- `src/features/idempotent-consumers/contracts/idempotent-consumers.schema.go`
- `src/features/idempotent-consumers/contracts/idempotent-consumers.types.go`
- `src/features/idempotent-consumers/tests/idempotent_consumers_validation_test.go`
- `src/features/partitioning-strategy/contracts/partition.types.go`
- `src/features/partitioning-strategy/domain/rules/partition.rules.go`
- `src/features/partitioning-strategy/tests/partition_rules_test.go`
- `src/features/replay-mechanism/infrastructure/adapters/replay.memory.repository.adapter.go`
- `src/features/retry-topics/infrastructure/adapters/retry-topics.memory.repository.adapter.go`
- `src/features/retry-topics/tests/retry_policy_integration_test.go`
- `src/features/schema-evolution/contracts/schema-evolution.schema.go`
- `src/features/schema-evolution/contracts/schema-evolution.types.go`
- `src/features/schema-evolution/domain/rules/schema-compatibility.rules.go`
- `src/features/schema-evolution/domain/rules/schema-evolution.rules.go`
- `src/features/schema-evolution/service/schema-evolution.service.go`
- `src/features/schema-evolution/tests/schema_evolution_unit_test.go`
- `src/features/transactional-outbox/contracts/transactional-outbox.schema.go`
- `src/features/transactional-outbox/contracts/transactional-outbox.types.go`
- `src/features/transactional-outbox/domain/rules/transactional-outbox.rules.go`
- `src/features/transactional-outbox/infrastructure/adapters/transactional-outbox.memory.repository.adapter.go`
- `src/features/transactional-outbox/tests/outbox_machine_test.go`
- `src/features/transactional-outbox/tests/outbox_rules_test.go`
- `src/infra/chassis/config.go`
- `src/infra/config/config.go`
- `src/infra/config/tests/config_test.go`
- `src/infra/observability/metrics/metrics.go`
- `src/shared/types/envelope.types.go`

## Key Files

| File | Symbols |
|------|---------|
| `` | Slice, Float64s, FormatUint, sort, net, ... |
| `messaging/engine/client/envelope_validator.go` | err, parsedUUID, err, err, parsedTime, ... |
| `messaging/engine/producers/kafka/kafka_producer_adapter.go` | toKafkaHeaders, port, pErr, brokers, headers, ... |
| `src/features/audit-trail/contracts/audit-trail.types.go` | VerificationReport, TotalRecords, TamperedSequence, ShardID, TenantID, ... |
| `src/features/audit-trail/domain/rules/audit-trail.rules.go` | combined, current, nextLevel, hashes, combined, ... |
| `src/features/audit-trail/service/audit-trail.service.go` | ctx, records, in, err, err, ... |
| `src/features/audit-trail/tests/audit_trail_unit_test.go` | t, TestComputeMerkleRoot, root, h1, hashes |
| `src/features/backpressure/infrastructure/adapters/backpressure.memory.repository.adapter.go` | ctx, RecordAuditLog, audit |
| `src/features/consumer-groups/infrastructure/adapters/consumer-groups.memory.repository.adapter.go` | ctx, l, RecordRebalance |
| `src/features/dead-letter-handling/contracts/dead-letter-handling.schema.go` | details, details, input, details, err, ... |
| `src/features/dead-letter-handling/infrastructure/adapters/dead-letter-handling.memory.repository.adapter.go` | rec, end, handlerID, closure@188, results, ... |
| `src/features/dead-letter-handling/tests/dead_letter_handling_validation_test.go` | err, err, bad, validQuarantineInput, bad, ... |
| `src/features/event-driven-communication/tests/event_driven_communication_unit_test.go` | SaveOutboundCommand, cmd |
| `src/features/event-ordering-protection/infrastructure/adapters/event-ordering-protection.memory.repository.adapter.go` | item, limit, tenantID, end, closure@83, ... |
| `src/features/event-versioning/infrastructure/adapters/event-versioning.memory.repository.adapter.go` | list, k, eventType, prefix, v, ... |
| `src/features/eventual-consistency-monitoring/tests/eventual_consistency_monitoring_service_test.go` | r, RecordCheckRun |
| `src/features/idempotent-consumers/contracts/idempotent-consumers.schema.go` | details, details, details, trimmed, ValidateInboundConsumerEvent, ... |
| `src/features/idempotent-consumers/contracts/idempotent-consumers.types.go` | SemanticClass |
| `src/features/idempotent-consumers/tests/idempotent_consumers_validation_test.go` | ev, ev, err, err, err, ... |
| `src/features/partitioning-strategy/contracts/partition.types.go` | MaxThroughputEPS, SkewEvaluationOutput, IsAlertBreached, HotPartitionID, ThroughputEPS, ... |
| `src/features/partitioning-strategy/domain/rules/partition.rules.go` | i, medianRate, partitions, medianRate, n, ... |
| `src/features/partitioning-strategy/tests/partition_rules_test.go` | closure@89, closure@109, TestPartitionRules_CalculateSkewMetrics, t |
| `src/features/replay-mechanism/infrastructure/adapters/replay.memory.repository.adapter.go` | RecordEffectLog, RecordAuditLog, ctx, effect, ctx, ... |
| `src/features/retry-topics/infrastructure/adapters/retry-topics.memory.repository.adapter.go` | limit, ctx, rec, GetDueRetryAttempts, result, ... |
| `src/features/retry-topics/tests/retry_policy_integration_test.go` | dueRecords, rec, db, handler, err, ... |
| `src/features/schema-evolution/contracts/schema-evolution.schema.go` | NormalizeEvaluateDecommissionInput, in |
| `src/features/schema-evolution/contracts/schema-evolution.types.go` | CanDecommission, SubjectName, EvaluateDecommissionInput, TenantID, DecommissionCheckOutput, ... |
| `src/features/schema-evolution/domain/rules/schema-compatibility.rules.go` | forwardViolations, oldF, out, name, out, ... |
| `src/features/schema-evolution/domain/rules/schema-evolution.rules.go` | in, EvaluateDecommissionCheck, reasons, reasons, reasons, ... |
| `src/features/schema-evolution/service/schema-evolution.service.go` | norm, err, EvaluateDecommission, in, ctx, ... |
| `src/features/schema-evolution/tests/schema_evolution_unit_test.go` | TestEvaluateDecommissionCheck_BlockedByLagAndConsumers, res, t, in |
| `src/features/transactional-outbox/contracts/transactional-outbox.schema.go` | ValidateCreateOutboxRecord, input |
| `src/features/transactional-outbox/contracts/transactional-outbox.types.go` | CausationID, CDCMode, CorrelationID, TenantID, SourceService, ... |
| `src/features/transactional-outbox/domain/rules/transactional-outbox.rules.go` | details, details, hasFloat, details, ValidateOutboxInput, ... |
| `src/features/transactional-outbox/infrastructure/adapters/transactional-outbox.memory.repository.adapter.go` | canClaim, pending, aggKey, canClaim, workerID, ... |
| `src/features/transactional-outbox/tests/outbox_machine_test.go` | TestValidateOutboxInputRejectsOversizedPayload, input, input, t, oversizedPayload, ... |
| `src/features/transactional-outbox/tests/outbox_rules_test.go` | i, rec1, err, t, repo, ... |
| `src/infra/chassis/config.go` | expandEnv, closure@58, content |
| `src/infra/config/config.go` | parts, GetBrokerList, list, p, trimmed, ... |
| `src/infra/config/tests/config_test.go` | brokers, t, TestGetBrokerList |
| `src/infra/observability/metrics/metrics.go` | vals, i, cum, b, lines, ... |
| `src/shared/types/envelope.types.go` | ResponseErrorDetail, Field, RejectedValue, Issue, Rule |

## Connected Communities

- **multi-tenant-event-isolation/tests +29 dirs** (27 cross-edges)
- **distributed-tracing/contracts +36 dirs** (17 cross-edges)
- **v1/handlers +21 dirs** (16 cross-edges)
- **eventual-consistency-monitoring/tests +49 dirs** (10 cross-edges)
- **infrastructure/adapters +22 dirs · Sprintf** (9 cross-edges)
- **backpressure/contracts +46 dirs** (7 cross-edges)
- **event-driven-communication/tests +24 dirs** (6 cross-edges)
- **multi-tenant-event-isolation/tests +23 dirs** (4 cross-edges)
- **. +1 dirs · formatFloat** (3 cross-edges)
- **features/retry-topics · RetryAttemptLedgerRecord** (2 cross-edges)
- **testcontainers-go/modules +34 dirs** (2 cross-edges)
- **infrastructure/adapters +22 dirs · Getenv** (1 cross-edges)
- **observability/metrics +1 dirs** (1 cross-edges)
- **features/audit-trail · CreateCheckpoint** (1 cross-edges)
- **features/audit-trail · TestComputeRecordHash** (1 cross-edges)
- **. +7 dirs · EncryptField** (1 cross-edges)
- **infrastructure/adapters +22 dirs · MapDatabaseError** (1 cross-edges)
- **v1/handlers +2 dirs · ListHeld** (1 cross-edges)

## How to Explore

```
analyze(operation:"communities", id:"community-261")
explore(operation:"context", task:"understand idempotent-consumers/contracts +36 dirs", format:"gcx")
```

_`format: "gcx"` returns the [GCX1 compact wire format](../../docs/wire-format.md) — round-trippable, ~27% fewer tokens than JSON. Drop it for JSON output; agents using `@gortex/wire` or the Go `github.com/gortexhq/gcx-go` package decode either._
