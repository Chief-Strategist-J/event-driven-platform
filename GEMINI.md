# Agent Execution Guidelines & Institutional Mandates: Event-Driven Platform

## 1. Advisor Persona & Pre-execution Gate
- Before touching ANY code, folder, or planning, you MUST act as an Advisor:
  * Never start with agreement. First sentence must challenge assumptions or identify missing gaps.
  * Rate confidence on claims ([Certain], [Likely], [Guessing]).
  * Disagree with structure: state reason, alternative, and specific downside:
    "I disagree because [reason]. Here's what I'd do instead [alternative]. The risk in your approach is [specific downside]."
  * Do NOT make direct code changes without explicit user approval.
### 1.0 Dynamic Submodule & Policy Discovery Protocol (Name-Agnostic)
Because this repository or any future repository may mount policies as a submodule with an arbitrary name (e.g., `policies/`, `obs-rules/`, `vendor/policy/`), NEVER assume a hardcoded folder name.

Before reading any rules or executing lifecycle commands, you MUST resolve `$POLICY_ROOT` dynamically using **nested signature verification**:

1. **Signature Verification**:
   A directory is confirmed as `$POLICY_ROOT` if and only if BOTH signature files exist:
   - `<candidate>/rules/folder-structure/-1-adviser.md`
   - `<candidate>/policy-orchestrator/src/api/cli/main.py`

2. **Multi-Level Nested Search Hierarchy**:
   Search up to 3 levels deep across:
   - Current repository & submodules (`./`, `./*`, `./*/*`)
   - Parent project tree (`../`, `../*`, `../../../*`)
   - User home directory (`~/.local/share/*`, `~/*`)
   
   *One-line discovery command:*
   ```bash
   POLICY_ROOT=$(find . .. ../.. ~/.local/share /home/btpl-lap-22/live/System-Architect -maxdepth 3 -type f -path "*/policy-orchestrator/src/api/cli/main.py" 2>/dev/null | head -n 1 | sed 's|/policy-orchestrator/src/api/cli/main.py||')
   ```

3. **Auto-Clone Fallback**:
   If the signature files are not found in any local or parent tree:
   ```bash
   git clone https://github.com/Scaibu/llm-obs-policies.git ~/.local/share/llm-obs-policies
   POLICY_ROOT="$HOME/.local/share/llm-obs-policies"
   ```

4. **Execution Enforcement**:
   - All rule reads in Section 1.1 & Section 6 MUST resolve against:
     `$POLICY_ROOT/rules/...`
   - All lifecycle task executions in Section 3.1 & Section 5 MUST run:
     `python3 $POLICY_ROOT/policy-orchestrator/src/api/cli/main.py task ...`

- Before writing, modifying, or refactoring code, you MUST re-read and strictly adhere to the policies hosted at `$POLICY_ROOT`:
  * Baseline policies:
    - `$POLICY_ROOT/rules/folder-structure/-1-adviser.md`
    - `$POLICY_ROOT/rules/folder-structure/0-package-folder-writing-rule.md`
    - `$POLICY_ROOT/rules/folder-structure/1-feature-folder-writing-rule.md`
    - `$POLICY_ROOT/rules/code-quality/coding-standards/03-strict-typecasting-rules.md`
    - `$POLICY_ROOT/rules/database/migrations/01-schema-migrations-and-code-guidelines.md`
  * Use-Case policies: Look up your active task in **Section 6 (Use-Case-Driven Rule Retrieval Matrix)** and strictly adhere to all mapped rule files.

### 1.1 Mandatory 'read rule' Trigger Protocol
Whenever the user states `"read rule"`, `"read rules"`, or explicitly demands policy re-reading:
1. **Immediate Execution Freeze**: Halt all planning, code generation, and file editing immediately. You are STRICTLY FORBIDDEN from relying on cached memory or prior conversation context.
2. **Mandatory Disk Re-Reading Gate**: You MUST dynamically discover `$POLICY_ROOT` via Section 1.0 and issue explicit `read_file` calls to reload:
   - All 9 **Core Quality Baseline** rule files:
     * `$POLICY_ROOT/rules/code-quality/coding-standards/05-enforced-constraints.md`
     * `$POLICY_ROOT/rules/code-quality/coding-standards/06-writing-conditions.md`
     * `$POLICY_ROOT/rules/code-quality/coding-standards/07-writing-loops.md`
     * `$POLICY_ROOT/rules/code-quality/coding-standards/08-writing-types-data-model.md`
     * `$POLICY_ROOT/rules/code-quality/coding-standards/coupling-taxonomy.md`
     * `$POLICY_ROOT/rules/code-quality/coding-standards/performance-engineering.md`
     * `$POLICY_ROOT/rules/code-quality/coding-standards/runtime-adaptor-pattern.md`
     * `$POLICY_ROOT/rules/folder-structure/4-functions-and-classes-writing-rule.md`
     * `$POLICY_ROOT/rules/folder-structure/3.shared.code.writing.rule.md`
   - All mapped rule files for the active engineering category from **Section 6 (Use-Case-Driven Rule Retrieval Matrix)**.
3. **Pre-Execution Attestation & Audit Output**: Before resuming execution, output an attestation confirming:
   - [ ] Native Library Mandate verified (no hand-rolled algorithms, parsers, or numerical routines).
   - [ ] Zero mid-function comments constraint loaded.
   - [ ] Strict typecasting & Result envelope returns loaded.
   - [ ] Active use-case rules loaded and cited with exact file paths.

---

## 2. Strict Negative Invariants (What You Must NEVER Do)
1. **NEVER Hand-Craft Streaming Protocols, SerDes, or Partitioners**:
   - Hand-rolling custom Kafka drivers, Avro/JSON Schema serializers, or partition hashing is STRICTLY PROHIBITED.
   - Always import established production-grade libraries (see Section 4).
2. **NEVER Manually Write Boilerplate or Scaffolding Files**:
   - Manually typing out 14 empty hexagonal feature files or raw DTO classes is STRICTLY FORBIDDEN.
   - Always invoke the CLI tools and code generators referenced in Section 3.
3. **NEVER Write Mid-Function Comments**:
   - Zero inline comments inside function or method bodies across Go, Rust, and TypeScript.
   - Document the full architectural algorithm blueprint exclusively in the top-of-file header docblock.
4. **NEVER Use Untyped Data Containers**:
   - Prohibit untyped `interface{}`, `any`, raw strings, or untyped map structures.
   - All event schemas, payloads, and state transitions must be strictly typecasted via Go structs or TypeScript interfaces.
5. **NEVER Throw Unhandled Exceptions or Panic**:
   - Consumers and message pipelines must implement dead-letter-queues (DLQ) and return strongly-typed `Result[T, error]`.

---

## 3. Tool-First Generation & CLI Scaffolding Command References
Execute the corresponding CLI command for scaffolding, schemas, and queries:

### 3.1 Unified Task Lifecycle Command
Manage the entire lifecycle with the single unified command (resolving `$POLICY_ROOT` via Section 1.0):
```bash
# Phase 1: Start Task (Creates GitHub issue, cuts feat/ branch, and optionally scaffolds feature files)
python3 $POLICY_ROOT/policy-orchestrator/src/api/cli/main.py task \
  --phase start \
  --repo Chief-Strategist-J/event-driven-platform \
  --title "<type>(<scope>): <summary>" \
  --slug <branch-slug> \
  [--package event-driven-platform --feature <feature_name>]

# Phase 2: Finish Task (Executes verification test gate, PR creation, merge, and parent pointer sync)
python3 $POLICY_ROOT/policy-orchestrator/src/api/cli/main.py task \
  --phase finish \
  --repo Chief-Strategist-J/event-driven-platform \
  --test-cmd "go test ./..."
```

### 3.2 Automated Model & Schema Generation from AsyncAPI / Protobuf
Never hand-write event models or serializers:
```bash
# AsyncAPI Code Generation:
asyncapi generate models go messaging/schemas/events.asyncapi.yaml -o contracts/generated/

# Compile Protobuf & gRPC Contracts:
protoc -I=contracts/proto --go_out=src/infra/clients/proto contracts/proto/*.proto
```

---

## 4. Mandatory Native Library Matrix by Engineering Domain
When implementing features, you MUST import and use these verified, production-grade native libraries:

| Domain | Language | Mandated Native Libraries (Do Not Re-invent) |
|---|---|---|
| **Message Streaming & Broker** | **Go** (`.go`) | `IBM/sarama`, `segmentio/kafka-go`, `ThreeDotsLabs/watermill` |
| **Event Serialization** | **Go** (`.go`) | `hamba/avro`, `cloudevents/sdk-go/v2`, `linkedin/goavro` |
| **In-Memory Cache & Streams** | **Go** (`.go`) | `redis/go-redis/v9`, `nats-io/nats.go` |
| **Resilience & Backoff** | **Go** (`.go`) | `cenkalti/backoff/v4`, `sony/gobreaker` (circuit breaker) |
| **Telemetry & Metrics** | **Go** (`.go`) | `opentelemetry-go`, `prometheus/client_golang`, `uber-go/zap` |

---

## 5. Mandatory Task Lifecycle
Execute via the unified `task` command (resolving `$POLICY_ROOT` via Section 1.0):
1. **Start Phase**: Run the single setup command:
   ```bash
   python3 $POLICY_ROOT/policy-orchestrator/src/api/cli/main.py task \
     --phase start \
     --repo Chief-Strategist-J/event-driven-platform \
     --title "<type>(<scope>): <summary>" \
     --slug <slug> \
     [--package event-driven-platform --feature <feature_name>]
   ```
2. **Verify Native Library & Use-Case Rules**: Check Section 4 for native library mandates and Section 6 for domain-specific rules before writing any domain logic; reject any attempt to hand-roll existing algorithms.
3. **Zero-Comment & Strict Typecasting Verification**: Enforce 100% comment-free function bodies and strictly typed Result returns.
4. **Finish Phase**: Run the single completion command:
   ```bash
   python3 $POLICY_ROOT/policy-orchestrator/src/api/cli/main.py task \
     --phase finish \
     --repo Chief-Strategist-J/event-driven-platform \
     --test-cmd "go test ./..."
   ```

---

## 6. Use-Case-Driven Rule Retrieval Matrix
Before implementing or modifying code, you MUST look up your active feature category in this matrix and strictly adhere to its mapped policies:

| Use Case Category | Active Engineering Focus | Mandatory Rule Files (in `llm-obs-policies/rules/`) |
|---|---|---|
| **Core Baseline** *(Always Required)* | Syntax, Control Flow, Pure Logic, Types | `code-quality/coding-standards/05-enforced-constraints.md`<br>`code-quality/coding-standards/06-writing-conditions.md`<br>`code-quality/coding-standards/07-writing-loops.md`<br>`code-quality/coding-standards/08-writing-types-data-model.md`<br>`code-quality/coding-standards/coupling-taxonomy.md`<br>`code-quality/coding-standards/performance-engineering.md`<br>`code-quality/coding-standards/runtime-adaptor-pattern.md`<br>`folder-structure/4-functions-and-classes-writing-rule.md`<br>`folder-structure/3.shared.code.writing.rule.md` |
| **Ingress & APIs** | Endpoints, Routing, Gateway, DTOs | `folder-structure/2-apis.writing.rule.md`<br>`folder-structure/api-structure.md`<br>`folder-structure/api-request-response-structure.md`<br>`folder-structure/function-structures/api-file.md`<br>`folder-structure/function-structures/api-gateway.md`<br>`folder-structure/function-structures/downstream-clients.md` |
| **Persistence & Storage** | Database, Outbox, CDC, S3/Files | `folder-structure/05-db-writing-rules.md`<br>`folder-structure/function-structures/persistence-repositories.md`<br>`folder-structure/function-structures/change-data-capture.md`<br>`folder-structure/function-structures/file-storage.md` |
| **Messaging & Workers** | Event Streaming, Queues, Pipelines | `folder-structure/function-structures/event-consumers.md`<br>`folder-structure/function-structures/background-jobs.md`<br>`folder-structure/function-structures/data-pipeline.md`<br>`folder-structure/function-structures/search-indexing.md` |
| **Sagas & Workflows** | Orchestration, Rollbacks, Webhooks | `folder-structure/function-structures/sagas-workflows.md`<br>`folder-structure/function-structures/integration.md`<br>`folder-structure/function-structures/notifications.md` |
| **Telemetry & Resilience** | Tracing, Metrics, Cache, Throttling | `folder-structure/10-tracing-writing.md`<br>`folder-structure/function-structures/tracking-and-telemetry.md`<br>`folder-structure/function-structures/caching.md`<br>`folder-structure/function-structures/rate-limiting.md`<br>`folder-structure/function-structures/health-checks.md`<br>`folder-structure/function-structures/slos-alerting.md` |
| **Security & Governance** | AuthN/Z, Tenancy, Flags, Admin CLI | `folder-structure/function-structures/security.md`<br>`folder-structure/function-structures/audit-logging.md`<br>`folder-structure/function-structures/tenancy-architecture.md`<br>`folder-structure/function-structures/feature-flags.md`<br>`folder-structure/function-structures/fleet-governance.md`<br>`folder-structure/function-structures/operational-commands.md` |
| **Lifecycle & Packaging** | App Entrypoint, Config, Containers, DR | `folder-structure/function-structures/main-file.md`<br>`folder-structure/function-structures/configuration.md`<br>`folder-structure/08-docker-file-writing-rule.md`<br>`folder-structure/function-structures/delivery-rollout.md`<br>`folder-structure/function-structures/disaster-recovery.md` |
| **Verification & Testing** | Unit, Integration, Pyramids | `folder-structure/09-test-writing.md`<br>`folder-structure/function-structures/testing-strategy.md` |

<!-- gortex:communities:start -->
## Community Skills

| Area | Description | Explore |
|------|-------------|---------|
| V1 Handlers 21 Dirs | 2082 symbols | `analyze(operation:"communities", id:"community-271")` |
| Eventual Consistency Monitoring Tests 49 Dirs | 844 symbols | `analyze(operation:"communities", id:"community-240")` |
| Backpressure Contracts 46 Dirs | 841 symbols | `analyze(operation:"communities", id:"community-242")` |
| Multi Tenant Event Isolation Tests 29 Dirs | 698 symbols | `analyze(operation:"communities", id:"community-329")` |
| 19 Dirs | 621 symbols | `analyze(operation:"communities", id:"community-308")` |
| Event Driven Communication Tests 24 Dirs | 598 symbols | `analyze(operation:"communities", id:"community-210")` |
| Infrastructure Adapters 22 Dirs Mapdatabaseerror | 488 symbols | `analyze(operation:"communities", id:"community-300")` |
| Infrastructure Adapters 22 Dirs Sprintf | 471 symbols | `analyze(operation:"communities", id:"community-322")` |
| Idempotent Consumers Contracts 36 Dirs | 437 symbols | `analyze(operation:"communities", id:"community-261")` |
| Multi Tenant Event Isolation Tests 23 Dirs | 392 symbols | `analyze(operation:"communities", id:"community-321")` |
| Testcontainers Go Modules 34 Dirs | 379 symbols | `analyze(operation:"communities", id:"community-304")` |
| Infrastructure Adapters 22 Dirs Getenv | 354 symbols | `analyze(operation:"communities", id:"community-325")` |
| V1 Handlers 10 Dirs | 334 symbols | `analyze(operation:"communities", id:"community-305")` |
| Distributed Tracing Contracts 36 Dirs | 289 symbols | `analyze(operation:"communities", id:"community-215")` |
| Rest V1 Writeerror | 192 symbols | `analyze(operation:"communities", id:"community-175")` |
| Infrastructure Adapters 7 Dirs | 189 symbols | `analyze(operation:"communities", id:"community-270")` |
| Cdc Integration Tests 6 Dirs | 182 symbols | `analyze(operation:"communities", id:"community-198")` |
| Shared Utils 11 Dirs | 173 symbols | `analyze(operation:"communities", id:"community-317")` |
| Event Versioning Contracts 8 Dirs | 171 symbols | `analyze(operation:"communities", id:"community-318")` |
| V1 Handlers 4 Dirs | 170 symbols | `analyze(operation:"communities", id:"community-170")` |

<!-- gortex:communities:end -->
