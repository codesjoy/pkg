<a name="unreleased"></a>
## [unreleased](https://github.com/codesjoy/pkg/compare/bf90a7e11916c68087c21f2808e8f5c3441c19aa...unreleased) (2026-12-14)
### Performance Improvements
- **transaction:** optimize hot paths, complexity, and hook semantics
- **utils:** optimize hot paths and allocations
- **xerror:** optimize error and reason generation
- **xevent:** simplify outbox sql and optimize hot paths
- **xgorm:** optimize hot paths, complexity, and query timeout
- **xkafka:** optimize hot paths, concurrency, and runtime complexity
- **xredis:** optimize logger, lock, and streams mq hot paths
### BREAKING CHANGE
remove unused ErrInvalidModel, ErrInvalidQuery, SliceElementError, and
IsInvalidModel symbols; tracer ignores gorm.ErrRecordNotFound as span error by default.

<a name="2026-09"></a>
## [2026-09](https://github.com/codesjoy/pkg/compare/d0ebbbd25e39584cf51f402a1fc527b62784254f...bf90a7e11916c68087c21f2808e8f5c3441c19aa) (2026-09-05)
### Bug Fixes
- **xevent:** simplify discard filtering and event binding
### Features
- **xevent:** add protovalidate middleware
- **xevent:** add dispatcher middleware
### BREAKING CHANGE
each event type accepts one typed handler; generated
On<Message> helpers now accept a single handler.

<a name="2026-08"></a>
## [2026-08](https://github.com/codesjoy/pkg/compare/0f76567fb6517f7449e2eb0ce0dcb652e92bb8f4...d0ebbbd25e39584cf51f402a1fc527b62784254f) (2026-08-24)
### Bug Fixes
- include module name in coverage output
- **xevent:** allow kafka publisher without default topic
### Features
- **xerror:** support generic error carriers
- **xerror:** add canonical code helpers
### Refactors
- remove aipsql and codesjoy-modelgen modules
- **xevent:** require explicit outbox migrations
### BREAKING CHANGE
remove the basic/aipsql and tools/codesjoy-modelgen modules
outbox gorm adapters no longer expose AutoMigrate.

<a name="2026-04"></a>
## [2026-04](https://github.com/codesjoy/pkg/compare/2e62ff5ff7453e6958e290d1331d7903e519f238...0f76567fb6517f7449e2eb0ce0dcb652e92bb8f4) (2026-04-11)
### Bug Fixes
- return per-item results for xevent batch sends
- remove local replace from published modules
- **transaction:** remove local replace from published modules
- **xevent:** use uuid relay owners for outbox
### Features
- **proto:** add topic to event options
- **protoc-gen-codesjoy-event:** generate topic methods
- **transaction:** extract shared transaction runners
- **xevent:** carry event topics through outbox and transports
- **xevent:** add outbox support and outbound adapters
- **xmongo:** add mongo client builder
### Performance Improvements
- add internal batch transport fast paths
- **outbox:** optimize postgres claim query
### Refactors
- **xevent:** split outbox into relay and debezium packages
### BREAKING CHANGE
imports move from xevent/outbox and xevent/outbox/gorm
to xevent/outbox/relay and xevent/outbox/relay/gorm.

<a name="2026-03"></a>
## [2026-03](https://github.com/codesjoy/pkg/compare/07c71a40111ab0f737994797388d5335dd0b6b9b...2e62ff5ff7453e6958e290d1331d7903e519f238) (2026-03-16)
### Bug Fixes
- **tools:** remove local replace from published proto plugins
- **xevent:** remove local replace from published modules
### Features
- **aipsql:** add offset page token helpers
- **aipsql:** split planner parts and add offset pagination
- **proto-ddd:** add shared ddd event proto module
- **proto-reason:** extract shared reason proto module
- **tools-ddd:** add protoc generator for xevent event methods
- **tools-google-aip:** add google aip protoc plugin
- **tools-google-aip:** add resource-level parent helpers
- **tools-google-aip:** add typed name formatting helpers
- **tools-modelgen:** improve inferred naming and timestamp handling
- **utils:** add xsync concurrency primitives
- **utils:** add map utilities with stdlib tests and docs
- **utils:** add xnet package and docs
- **xevent:** add transport-agnostic event contracts and kafka adapter
- **xevent:** add jetstream nats adapter
- **xgorm:** add sharding and dbresolver support
- **xnats:** add nats and jetstream helpers
- **xnats:** add ordered jetstream consumer runtime
- **xredis:** add ordered redis streams mq support
- **xredis:** add distributed lock with optional redlock
- **xredis:** add native redis client with observability hooks
### Refactors
- **aipsql:** simplify query planner output
- **aipsql:** simplify parser and planner helper flow
- **aipsql:** reorganize filter planner and pagination code
- **snowflake:** simplify worker update field handling
- **tools-event:** rename protoc-gen-codesjoy-ddd to protoc-gen-codesjoy-event
- **tools-google-aip:** focus plugin on resource names
- **tools-modelgen:** simplify generator and resolve flow
- **tools-modelgen:** infer database from dsn only
- **tools-reason:** simplify reason generation flow
- **utils:** simplify xnet and xsync helper flow
- **xerror:** simplify error message composition
- **xgorm:** simplify setup and metrics orchestration
- **xgorm:** simplify config and transaction helpers
- **xjwt:** simplify ec curve byte-size mapping
- **xkafka:** simplify package layout
- **xkafka:** simplify config validation and runtime flow
- **xnats:** consolidate shared helpers and tests
- **xredis:** simplify package layout
- **xredis:** simplify config normalization and options
### BREAKING CHANGE
codesjoy-modelgen no longer accepts --dialect; database type is inferred from --dsn
QueryPlan no longer exposes intermediate fragments.
 Callers must use plan.NextPageToken(rows) after executing the current
 page.

<a name="2026-02"></a>
## [2026-02](https://github.com/codesjoy/pkg/compare/430b0d00236e2a14c87ed42a56ffcb50dcc5a739...07c71a40111ab0f737994797388d5335dd0b6b9b) (2026-02-27)
### Features
- **aipsql:** add aip sql planner parser and filters
- **snowflake:** add distributed id generator module
- **tools:** add protoc-gen-codesjoy-reason with buf example
- **tools-modelgen:** add modelgen tool with tests and example
- **utils:** add shared utility packages and tests
- **xerror:** add framework-agnostic domain error module
- **xgorm:** add enhanced gorm utilities module
- **xjwt:** add jwt key and jwk utility module
- **xkafka:** add runnable examples module
- **xkafka:** add otel trace middleware and docs
- **xkafka:** add producer sync batch async support
- **xkafka:** add consumer runtimes and middleware core
