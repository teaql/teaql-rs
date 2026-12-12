# TeaQL Rust Runtime Guide

Reference details for the runtime and its extension points. Start with the
[README](README.md) for the application-facing APIs and runnable examples.

Current published versions and acceptance status are tracked in
[TeaQL Conformance](https://github.com/teaql/teaql-conformance). Individual
verification notes below describe their own scope, not all-provider parity.

## Sensitive log data

Runtime diagnostic logs redact payload values by default, before delivery to
file, console, buffers, or custom logging sinks. Selecting a diagnostic sink
alone does not authorize plaintext. For controlled troubleshooting only:

```bash
export TEAQL_ALLOW_SENSITIVE_PLAINTEXT_LOGS=I_UNDERSTAND_SENSITIVE_DATA_MAY_BE_WRITTEN_TO_DISK
```

Only this exact value enables plaintext permission; empty values, `true`, and
whitespace variants do not. Enabling it emits a warning. Credential-classified
fields remain redacted. The flag does not force every sink to expose values.
SQL without reliable field/literal provenance may be suppressed and marked
`NOT REPLAYABLE`. Execution parameters and persisted business data are unchanged.

Do not put sensitive data in free-text comments or purpose declarations.
TeaQL cannot govern arbitrary application prints or independent driver loggers;
configure those separately. This setting does not erase older plaintext files.
Restrict access and retention when using plaintext diagnostics, then unset the
variable and restart processes when troubleshooting is complete.

[![OpenSSF Best Practices](https://www.bestpractices.dev/projects/13608/badge)](https://www.bestpractices.dev/projects/13608)

**TeaQL is an AI-native runtime designed for Coding Agents and modern application development.**

While traditional frameworks assume a human is writing every line of code, TeaQL provides a strict, typed, and auditable Capability Sandbox tailored specifically for autonomous AI Agents (and humans) to execute code securely.

## Recommended Agent Harness

When building database-backed applications with the TeaQL Rust runtime, we
recommend using it together with the [TeaQL Agent Kit](https://github.com/teaql/teaql-agent-kit).
The Agent Kit is TeaQL's continuously evolving **Harness Engineering** method.
It gives coding agents a model-mediated, executable workflow for domain
modeling, deterministic evaluation and repair, code generation, implementation,
and evidence-based verification as the generator and runtimes evolve.

### The Five Safeguards of AI Coding

TeaQL governs operations performed through its runtime APIs. It does not sandbox
arbitrary application code or replace operating-system controls. Its safeguards are:

1. **Mandatory Identity (UserContext):** Every operation must pass through a runtime `UserContext`. The system explicitly records whether the action was performed by a human or an AI Agent.
2. **Intent Auditing (Typestate/Builder):** Agents cannot simply call `.execute()`. They are forced by the compiler to declare their intent using `.purpose()` (for reads) or `.audit_as()` (for writes) before the execution terminal is unlocked.
3. **Capability Sandbox (SPI/Features):** Dangerous operations (HTTP, File IO, Message Queues) are physically isolated. Separate crates/features make runtime capabilities explicit; they do not prevent application code from using other libraries or the standard library.
4. **Graph Mutability Control:** Agents do not manually assemble SQL `UPDATE`s or relationship loops. They operate on typed Entity Graphs (`save_graph`), reducing hallucination-induced data corruption.
5. **Universal Error Translation:** The runtime intercepts infrastructure errors and translates them into semantic business codes, preventing the Agent from getting stuck in stack trace loops.

---

TeaQL is a DDD-oriented data runtime for applications that want generated,
typed domain APIs instead of hand-written repository boilerplate.

The Rust workspace provides the runtime pieces: entity metadata, a query AST,
SQL compilation, relation enhancement, graph writes, checkers, mutation events,
and PostgreSQL, MySQL, and SQLite executors. The sibling `teaql-code-gen`
project can turn a compact domain model into a typed Rust service crate with
entity structs, `Q::merchants()`-style query builders, behavior/checker hooks,
and audited graph-save entrypoints.

### Required request intent and version compatibility

Query and Mutation Requests own a non-blank `comment`; Query also owns a
non-blank `purpose`. Generated queries supply these through
`.comment("what").purpose("why")`, and generated writes transfer
`.audit_as("reason")` into the Mutation Request. Callers do not supply a second
audit-reason field. Missing intent fails before provider access even when SQL
logging is disabled. Context and trace frames cannot fill a missing comment.

Low-level adapters use validated `QueryIntent` and `MutationIntent` values.
Mutation payloads are now `MutationCommand`; construct their envelope with
`MutationCommand::Insert(command).request("reason")?` rather than the old
`MutationRequest::Insert(command)` variant. Batches require their own root
comment. Derived relation and Facet queries inherit root intent; mutation
readback inherits its originating reason and has an explicit runtime purpose.

Native batch SQL and readback inherit the batch's root Comment while retaining
each item's local trace lineage. Safe logs account for sensitive values in
other batch items, including prior values; execution bindings and caller intent
are unchanged. This is native request coverage, not completion of the full
generated Trace Chain graph ([#239](https://github.com/teaql/teaql-rs/issues/239)).

The dedicated [generated Trace Chain example](examples/trace-chain/README.md)
now checks the six-entity mixed graph, three relation levels, concurrent saves,
same-type insert/update batches and write/readback failures at actual command,
SQL and committed safe-audit boundaries. Existing runtime telemetry confirms
the prepared batch path; each batch currently executes separate physical
statements, not one bulk SQL statement. Separate SQLite lower-ledger tests verify IDs allocated during save;
immutable scope rebinding preserves ancestors and does not rewrite mutation
payloads or put lineage on Context. Full case and internal-artifact gates remain
incomplete; these are local source results, not all-provider acceptance.

The controlled example gate also runs a small native SQLite relation fixture.
Nested row hydration executes each requested branch once for the child batch,
retains original attachment keys across filtered/aliased references and sibling
loads, and does not replace explicitly filtered null with an inverse reference.
Its 32 combinations cover window/probe loading and diagnostic logging on/off;
logged cases assert real SQL count and exact runtime-created relation paths.
This native fixture is distinct from generated flat identity-graph acceptance.
Relation aggregates additionally retain pre-hydration keys across filtered
forward references and aggregate aliases. Their SQL uses the model's relation
name and original request root. Native row/typed-flat checks cover sixteen
logging/filter/name combinations plus a sequential alias regression; these do
not prove filtered visibility when separate graph branches share a target.

SQLite now holds an operation-owned connection lease for the entire transaction.
Its low-level `SqlTransactionTransport::Tx` is a non-cloneable
`SqliteTransaction`, not a cloned `SqliteMutationExecutor`; use the transaction
returned by `begin_sql()` for its I/O. Drop/cancellation rolls back before
releasing the lease. Generated Context Q/E/save calls keep their spelling.
See the [SQLite provider guide](teaql-provider-sqlite/README.md) for the
concurrency boundary ([#240](https://github.com/teaql/teaql-rs/issues/240)).

Use the paired runtime and generator when regenerating libraries; changed
Facet and persistence templates must be verified together. The retained request
tests are `teaql-data-service/tests/request_intent_vectors.rs` and
`teaql-runtime/tests/trace_chain_requests.rs`; run the complete local example
gate with `./examples/verify-runtime-examples.sh`.

TeaQL is not trying to be a general replacement for Diesel, SeaORM, or direct
`sqlx` use:

- use TeaQL when the domain model is central, relation graphs matter, and you
  want generated high-level APIs that resemble the Java TeaQL style;
- use Diesel or SeaORM when you want a conventional Rust ORM with a broad
  ecosystem;
- use `sqlx` directly when explicit SQL is the right abstraction and generated
  domain APIs would get in the way.

The Rust rewrite keeps the scope deliberately narrow:

- PostgreSQL, MySQL, and SQLite database providers
- Rust-native metadata and query AST
- SQL compiler and runtime separated from optional web and cache integrations
- compatibility with every Java implementation detail is not a goal, but the
  high-level TeaQL programming model is being carried over where it is useful

For the latest published Rust runtime package, see
[`teaql-runtime` on crates.io](https://crates.io/crates/teaql-runtime).
The `main` branch can contain changes that have not yet been packaged; use a
specific released version when validating a downloaded artifact.
For release provenance, run `./scripts/verify-release-provenance.sh <version>`
from a checkout with the relevant tags and signing public key. It compares the
archives for every crate in the retained public-release contract with crates.io
checksums, requires one VCS source commit, and verifies that `v<version>` is
signed and points to that commit. Run the script with `--list-crates` to inspect
the exact current package boundary instead of relying on a duplicated count in
documentation.
This is a provenance gate, not a functional database-conformance test.

For a new release, first push the signed `v<version>` tag on the exact
`origin/main` commit, then run `./publish.sh <version> --check-only`. A green
preflight permits `./publish.sh <version>` to publish the retained public-package
boundary in dependency order with Cargo verification enabled. The publisher is
resume-safe only when an existing archive has the expected checksum and clean
VCS source; it finishes by running the provenance gate above. It intentionally
refuses dirty trees, unsigned or unpushed tags, non-main source, and manifest
version drift.

The framework-independent `teaql-tfp-endpoint` crate is part of that public
boundary. It carries the trusted TFP request policy, wire metadata, alias
normalization, and collision/unknown-field diagnostics; it is not an internal
detail of the optional Axum integration.
For the frozen `5.0.1` release, run the retained
`release-fixtures/tfp-wire-profile` consumer locally before merging the
hardening PR. Once `published-tfp-wire-replay.yml` is on the default branch,
dispatch it with each exact later version. The replay rejects path, Git,
mixed-version, checksum-free, dirty, and wrong-VCS-source resolution before
executing the wire-alias, canonical Checker path, submitted-source path,
collision, and unknown-field assertions.

## Security Foundations

TeaQL Rust is a server-side security reference runtime. Ordinary Query and
Mutation logging is default-on: it retains declared intent, trace, safely
expanded SQL, timing and outcome. Ordinary parameters remain visible; sensitive
parameters use field-aware masking. Plaintext sensitive values require opt-in.
The framework-independent TFP
endpoint applies trusted request policy, bounded query rules, tenant scope,
writable-field policy, and optimistic version at the provider boundary.

Boundary-facing entity references are issued and consumed through
`UserContext`, not by serializing raw internal IDs or by treating decryption as
authorization:

```rust
use std::{sync::Arc, time::Duration};
use teaql_runtime::{
    ContextBoundReferenceRuntime, DeploymentProfile, ReferenceDocumentScope,
    ReferenceIdentity, ReferenceKey, StaticReferenceKeyProvider,
    TrustedReferencePrincipal, UserContext,
};

let keys = Arc::new(StaticReferenceKeyProvider::new(
    "k3",
    [ReferenceKey::new("k3", active_master_key_bytes)?],
)?);
let runtime = Arc::new(ContextBoundReferenceRuntime::from_process_environment(
    DeploymentProfile::Production,
    "order-service",
    "production",
    keys,
    current_authorization_policy,
)?);
let context = UserContext::new()
    .with_round_trip_reference_runtime(runtime)
    .with_trusted_reference_principal(TrustedReferencePrincipal::new(
        "oidc", "alice", "Platform", 1,
    )?);
let document = ReferenceDocumentScope::new(
    "order-edit-1001", "edit-order", "Order", 1001, 7,
)?;
let reference = context.reference_for(
    ReferenceIdentity::new("OrderItem", 42, 3)?,
    &document,
    Duration::from_secs(900),
)?;
let wire_value = context.serialize_reference(&reference)?;
let returned = context.deserialize_reference(&wire_value)?;
let resolved = context.resolve_reference(&returned, "OrderItem", &document)?;
```

The `tqr1` AES-256-GCM envelope uses HKDF-SHA-256 and random 96-bit nonces. It
binds a reference to service, environment, Domain Root, stable Actor identity,
document/purpose, Aggregate identity/revision, entity type/identity/version,
and lifetime. The key-provider SPI supports one current encryption key plus
decode-only previous keys. Current authorization is checked both when a
reference is issued and when it returns.

For aggregate editing, the Rust runtime also provides the first bounded
`tqd1` document-snapshot POC. A generated or application-owned
`ContextBoundDocumentService` loads and projects the aggregate, while the
runtime authenticates the document-local row map, loaded/writable surface,
relation completeness, allowed mutations and optimistic versions. Application
code enters through `UserContext::open_document` and
`UserContext::accept_document`; it never receives decoded persistence IDs as a
general utility. Run the retained proof with:

```bash
cargo test -p teaql-examples --test context_bound_order_document
```

This is a bounded single-backend capability, not a seven-runtime portability
claim or a general public generated API guarantee.

Local debugging can expose the original ID/version only when the process starts
in a development or test profile with the exact acknowledgement below:

```text
TEAQL_UNSAFE_EXPOSE_RAW_ENTITY_IDS=I_UNDERSTAND_THIS_EXPOSES_INTERNAL_ENTITY_IDS_FOR_LOCAL_DEBUGGING_ONLY
```

Near matches leave governed mode enabled. The same setting in production fails
startup. Raw mode emits an ERROR-level downgrade notice and does not bypass
authorization, type/version checks, projection, Checker/Fix, audit, or Mutation
Ledger rules. See `cargo run -p teaql-examples --bin round_trip_references` and
the canonical [context-bound round-trip reference design](https://github.com/teaql/teaql-conformance/blob/main/design/context-bound-round-trip-references.md).

## Cloud Integration

TeaQL provides cloud-native crates for embedding Rust services into Java (Spring Cloud) microservice architectures:

```rust
use teaql_cloud_starter::CloudApp;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    CloudApp::new()
        .nacos("127.0.0.1:8848")
        .namespace("production")
        .service_name("order-service-rust")
        .port(8080)
        .routes(my_business_routes())
        .start()
        .await?;
    Ok(())
}
```

| Crate | Purpose |
|-------|---------|
| `teaql-cloud-core` | Backend-agnostic traits (ServiceRegistry, ServiceDiscovery, ConfigSource, HealthIndicator, MetricsCollector) |
| `teaql-cloud-actuator` | Spring Boot Actuator-compatible endpoints (health, info, metrics) |
| `teaql-cloud-nacos` | Nacos v2 gRPC implementation |
| `teaql-cloud-starter` | One-line bootstrap — connects Nacos, registers service, starts HTTP, graceful shutdown |

See [design document](docs/2026-07-20-cloud-integration-design.md) for details.

## Build & Install

To build TeaQL from source:

```bash
git clone https://github.com/teaql/teaql-rs.git
cd teaql-rs
cargo build --workspace --all-targets --exclude teaql-provider-linux
```

On Linux, include the `/proc` data provider with `cargo build --all-targets`.

To use TeaQL in your project, add the relevant crates to your `Cargo.toml`:

```toml
[dependencies]
teaql-core = "5.0.6"
# Add other providers as needed
```

## Try It

The quickest demo uses SQLite in memory and needs no database server:

```bash
cargo run -p teaql-examples --bin sqlite_relations_graph
```

It bootstraps the schema, submits an `Order` graph containing `OrderLine` and
`Product` objects, fetches the order again, and prints the typed result.

For a smaller schema/bootstrap and CRUD path:

```bash
cargo run -p teaql-examples --bin sqlite_schema_crud
```

For generated-service style APIs, use `teaql-code-gen` to generate a service
crate and write application code against `Q`:

```rust
use crm_erp_service::Q;

let platforms = Q::platforms()
    .select_merchant_list_with(
        Q::merchants()
            .select_name()
            .with_name_containing("TeaQL"),
    )
    .comment("Load platforms with filtered merchant names")
    .purpose("Displaying platform-merchant overview for dashboard")
    .execute_for_list(&ctx)
    .await?;
```

## Workspace layout

- `teaql-core`: metadata, entity traits, base entity data, values, filters, ordering, aggregates, query model, and `SmartList<T>`
- `teaql-sql`: SQL dialect trait, compiled query types, DDL helpers, and AST-to-SQL compiler
- `teaql-runtime`: minimal runtime mechanism, `UserContext`, metadata lookup, repository boundary, repository registry, behavior registry, checker registry, entity event sink, id generation, `RuntimeModule`, and in-memory execution
- `teaql-provider-postgres`: PostgreSQL native adapter (deadpool-postgres), schema bootstrap, transaction wrapper, row decoding, and ID-space generator
- `teaql-provider-sqlite`: SQLite native adapter (rusqlite), schema bootstrap, transaction wrapper, row decoding, and ID-space generator
- `teaql-provider-mysql`: MySQL native adapter (mysql_async), schema bootstrap, transaction wrapper, row decoding, and ID-space generator
- `teaql-data-service`: database-neutral query and mutation service contracts
- `teaql-web-integration-axum`: Axum integration for TeaQL web responses and request contexts
- `teaql-cache-integration-redis`: Redis-backed runtime cache and ownership-safe Remote Lock integration
- `teaql-provider-meilisearch`: Meilisearch query provider
- `teaql-provider-linux`: Linux `/proc` data provider
- `teaql-macros`: `TeaqlEntity` derive macro plus attribute parsing and record/entity mapping generation

## Current scope

The Rust implementation currently covers the core TeaQL runtime:

- **Typed domain model** — Entity and relation metadata, `TeaqlEntity`
  derive support, typed entity mapping, and `SmartList<T>`.
- **Queries and aggregates** — Filters, projections, sorting, pagination,
  subqueries, relation loading, grouped aggregates, and `HAVING`.
- **Audited persistence** — Create, update, soft delete, recover,
  optimistic locking, transactions, and audited entity-graph saves.
- **Runtime governance** — `UserContext`, repository behavior hooks,
  checkers, translated validation messages, mutation events, and ID generation.
- **Relation graphs** — Typed nested relation enhancement, aggregate
  relations, graph planning, references, removal, and missing-child handling.
- **Providers and integrations** — PostgreSQL, MySQL, SQLite, in-memory,
  Meilisearch, Linux `/proc`, Axum, Redis, and cloud integration crates.

See [Workspace layout](#workspace-layout) for crate responsibilities,
[Typed entities](#typed-entities-and-smartlistt), and
[Typed relation enhancement](#typed-relation-enhancement) for examples.

## Typed entities and `SmartList<T>`

`TeaqlEntity` derive now generates both metadata and typed `Entity` mapping.
Entity data-service APIs can return either raw `Record` rows or typed
`SmartList<T>` collections.

```rust
use teaql_core::{Expr, SelectQuery, SmartList, TeaqlEntity};
use teaql_macros::TeaqlEntity;
use teaql_runtime::PurposedSelectQuery;

#[derive(Clone, Debug, Default, TeaqlEntity)]
#[teaql(entity = "CatalogProduct", table = "catalog_product_data")]
struct CatalogProductRow {
    #[teaql(id, column = "id")]
    id: u64,
    #[teaql(version, column = "version")]
    version: i64,
    #[teaql(column = "name")]
    name: String,
}

let query = PurposedSelectQuery::new(
    SelectQuery::new("CatalogProduct")
        .filter(Expr::eq("name", "desk"))
        .comment("Load catalog products named desk"),
    "Display matching catalog products",
);
let products: SmartList<CatalogProductRow> =
    data_service.fetch_entities::<CatalogProductRow>(&query).await?;
```

`SmartList<T>` keeps TeaQL-style list metadata alongside the typed rows:

- `data`
- `total_count`
- `aggregations`
- `summary`

When the entity defines `#[teaql(id)]` or `#[teaql(version)]`, `SmartList<T>` also exposes:

- `ids()`
- `versions()`
- `into_records()`

### Readonly dynamic properties and version compatibility

Entities with a `#[teaql(dynamic)]` carrier expose the runtime `Entity` trait's
borrowed property API. Use the full `_`-prefixed name:

```rust
let value = entity.dynamic_property("_item_count"); // Option<&teaql_core::Value>
let present = entity.has_dynamic_property("_item_count");
```

Missing properties and explicit null both read as `None`; presence distinguishes
them. Zero, false and empty text remain values. Reads borrow the existing payload,
do not fetch data, and do not change loaded markers or mutation intent. JSON-loaded
nonnull properties retain their `Value::Json` representation. Native fields and
persistent `#` extensions use their own APIs and cannot be read through this one.
Fixed-field NotLoaded behavior and persistent dynamic-field wrappers are unchanged.

The shared-load-state example verifies the API on a generated School with zero
allocation and provider entry in repeated reads. Coverage is retained in that example; it does not by itself establish a
query-latency improvement or all-provider acceptance.

## Typed relation enhancement

`fetch_enhanced_entities::<T>()` runs record-based relation enhancement first, then converts the
result into typed nested entities.

```rust
use teaql_core::{SelectQuery, SmartList, TeaqlEntity};
use teaql_macros::TeaqlEntity;
use teaql_runtime::PurposedSelectQuery;

#[derive(Clone, Debug, Default, TeaqlEntity)]
#[teaql(entity = "Product", table = "product_data")]
struct ProductRow {
    #[teaql(id, column = "id")]
    id: u64,
    #[teaql(version, column = "version")]
    version: i64,
    #[teaql(column = "name")]
    name: String,
}

#[derive(Clone, Debug, Default, TeaqlEntity)]
#[teaql(entity = "OrderLine", table = "order_line_data")]
struct OrderLineRow {
    #[teaql(id, column = "id")]
    id: u64,
    #[teaql(version, column = "version")]
    version: i64,
    #[teaql(column = "order_id")]
    order_id: u64,
    #[teaql(column = "product_id")]
    product_id: u64,
    #[teaql(
        relation(
            target = "Product",
            local_key = "product_id",
            foreign_key = "id"
        )
    )]
    product: Option<ProductRow>,
}

#[derive(Clone, Debug, Default, TeaqlEntity)]
#[teaql(entity = "Order", table = "order_data")]
struct OrderRow {
    #[teaql(id, column = "id")]
    id: u64,
    #[teaql(version, column = "version")]
    version: i64,
    #[teaql(
        relation(
            target = "OrderLine",
            local_key = "id",
            foreign_key = "order_id",
            many
        )
    )]
    lines: SmartList<OrderLineRow>,
}

let query = PurposedSelectQuery::new(
    SelectQuery::new("Order").comment("Load orders and configured relations"),
    "Display orders and configured relations",
);
let orders: SmartList<OrderRow> =
    data_service.fetch_enhanced_entities::<OrderRow>(&query).await?;
```

For nested enhancement, register relation paths from repository behavior, for example:

- `lines`
- `lines.product`

## Database provider schema bootstrap

Schema setup is implemented by the selected database provider, but exposed through
the database-neutral runtime entry point:

```rust
ctx.ensure_schema().await?;
```

Each database provider exposes a registration helper that installs its dialect,
executor, and schema provider into `UserContext`.

PostgreSQL:

```rust
use teaql_provider_postgres::{
    PgMutationExecutor, PostgresProviderExt,
};

ctx.use_postgres_provider(PgMutationExecutor::new(pg_pool));
ctx.ensure_schema().await?;
```

SQLite:

```rust
use rusqlite::Connection;
use teaql_provider_sqlite::{SqliteMutationExecutor, SqliteProviderExt};

let executor = SqliteMutationExecutor::from_connection(Connection::open("app.db")?);
ctx.use_sqlite_provider(executor);
ctx.ensure_schema().await?;
```

MySQL:

```rust
use teaql_provider_mysql::{
    MysqlMutationExecutor, MysqlProviderExt,
};

ctx.use_mysql_provider(MysqlMutationExecutor::new(mysql_pool));
ctx.ensure_schema().await?;
```

Current `ensure_schema` scope:

- create missing tables
- add missing columns to existing tables
- do not attempt destructive migrations such as drop column, type rewrite, or primary-key rebuild

## Examples

The [order line editor](examples/order-line-editor/README.md) runs a complete quantity update using protected object references.

Runnable examples live in the `teaql-examples` workspace package:

```bash
cargo run -p teaql-examples --bin sqlite_schema_crud
cargo run -p teaql-examples --bin sqlite_relations_graph
cargo run -p teaql-examples --bin school_example
cargo run -p teaql-examples --bin test_default_log
```

Current examples cover:

- SQLite schema bootstrap, audited create/update/delete, and typed entity fetch
- SQLite entity graph writes and typed relation enhancement
- audited graph saves through `entity.audit_as("why").save(&ctx)`
- default SQL trace-log output

Ledger-backed `save(&ctx)` reads the authoritative persisted root row on the
write transaction before committing. The returned typed entity therefore uses
database-generated IDs, defaults and actual versions from that transaction,
including an existing soft-delete tombstone. If the readback fails, the write
transaction rolls back and the mutation ledger remains retryable. An executor
already bound to an outer transaction uses that same executor and leaves commit
or rollback to its owner. See [issue #127](https://github.com/teaql/teaql-rs/issues/127)
for the retained concurrency and rollback regression.

## Live SQL provider verification

The PostgreSQL and MySQL provider tests contain real-database cases that return
early when their URL is absent. A green plain `cargo test` result therefore does
not by itself prove those cases executed. Use the retained gate instead:

```bash
TEAQL_TEST_POSTGRES_URL='postgresql://<user>:<password>@<host>/<dedicated-db>' \
TEAQL_TEST_MYSQL_URL='mysql://<user>:<password>@<host>/<dedicated-db>' \
  scripts/verify-live-sql-providers.sh
```

Create a disposable database named `teaql_rust_provider_*` on each engine first.
The script rejects missing URLs and other database names, then runs the complete
SQLite, PostgreSQL and MySQL provider suites. It does **not** create or drop the
databases; the caller must verify and clean up those exact test databases after
the run. The provider tests create and remove fixed-name fixture tables within
them, so never point this gate at a shared or production database.

## Environment Variables

TeaQL supports the following environment variables for configuration and debugging:

- `TEAQL_LOG_ENDPOINT`: Sends internal execution logs to `stdout` or appends them to the specified file path.
- `TEAQL_LOG_FORMAT`: Controls the format of the output log specified by `TEAQL_LOG_ENDPOINT`. Can be set to `json` (or `debug`) for structured JSON logging, or `human` (default) for human-readable output.
- `TEAQL_DOMAIN`: Sets the default log filename to `<domain>.log` when `TEAQL_LOG_ENDPOINT` is not set.

## Reporting Bugs

If you find a bug, please create an issue on [GitHub Issues](https://github.com/teaql/teaql-rs/issues).
Please include as much detail as possible, such as TeaQL version, Rust version, database type, and steps to reproduce.
For security vulnerabilities, please see our [Security Policy](SECURITY.md).

## Coverage and future work

Published versions, source checks and open provider/feature gates are tracked
in [TeaQL Conformance](https://github.com/teaql/teaql-conformance). A green local
suite does not establish live database coverage for skipped integrations.
