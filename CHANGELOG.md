# Changelog

All notable changes to Mule packages will be documented in this file.

## [Unreleased]

## [v4.0.0] - 2026-11-27

### Added

- Added modular enqueue, execution, lifecycle, and workload metadata extension points so optional runtime capabilities compose without expanding the core handler model.
- Added `Mule.DurableActions.Governance` with fixed and adaptive concurrency, rate limits, circuit breaking, durable capacity deferral, policy scopes for lanes, actions, tenants, and resources, runtime diagnostics, and operational overrides.
- Added Governance Control Plane projections, commands, dashboards, policy catalogs, and event-driven UI updates for local and central deployments.
- Added a Recovery Workbench with side-effect-free failure previews, fingerprint grouping, eligible-action selection, durable bulk replay commands, tracked batch outcomes, and an optional operations UI.
- Added `Mule.DurableActions.Payloads` with stable contracts, versioned upcasting, SHA-256 integrity validation, AES-GCM protection, key rotation reads, and pluggable external payload storage.
- Added `Mule.DurableActions.OpenTelemetry` with durable trace propagation, execution activities, action and workload tags, runtime metrics, and host-owned exporter configuration.
- Added `Mule.DurableActions.MultiTenancy` and its Scheduling bridge with ambient tenant and resource propagation, enqueue and execution authorization, durable context snapshots, and isolated scheduled work.
- Added `Mule.DurableActions.Results` with ordered progress checkpoints, idempotent final results, lifecycle publication controls, provider-neutral EF Core persistence, Control Plane projections, and an optional result explorer UI.
- Added `Mule.DurableActions.ExecutionPlans` with typed DAG and step keys, dependency validation, batched ready-step claims, deterministic dispatch deduplication, startup reconciliation, cancellation, configurable branch failure behavior, and payload-pipeline integration.
- Added provider-neutral EF Core execution-plan persistence with optimistic multi-replica leases, host model customization, and automatic DbContext model composition without manual `OnModelCreating` changes.
- Added Execution Plans Control Plane capabilities, local and central projections, AG Grid plan catalog, dependency inspector, copy controls, scoped filters, and event-driven invalidation.
- Added optional module composition for Governance, Recovery, Results, and Execution Plans so server projections and Razor UI assets load only when explicitly registered.
- Added local Control Plane sample flows for multi-tenant results and two-step execution plans, focused unit and integration suites with 100% line and branch coverage for the new packages, full-solution validation, and an Execution Plans API benchmark.

## [v3.1.0] - 2026-11-27

### Added

- Added `Mule.DurableActions.Scheduling` with typed `IMuleTask` and `IMuleTask<TRequest>` handlers, durable one-time enqueue, runtime recurring schedules, startup registrations, cron and timezone support, request snapshots, deterministic jitter, and typed task names and keys.
- Added configurable misfire and overlap policies, bounded catch-up, execution windows, maximum occurrences, pause, resume, manual trigger, delete, retention cleanup, and scheduled or polling coordination modes.
- Added batched occurrence materialization, startup recovery, lease-based multi-replica ownership, optimistic concurrency, monotonic terminal states, and protection against enqueue-versus-completion races.
- Added `Mule.DurableActions.Scheduling.EntityFrameworkCore` with provider-neutral persistence, automatic host `DbContext` model composition, shared transactions, and host configuration hooks for schedule and occurrence entities.
- Added `Mule.DurableActions.Scheduling.ControlPlane` with journaled lifecycle events, local and central projections, dashboard queries, and pause, resume, trigger, and delete commands.
- Added `Mule.DurableActions.Scheduling.ControlPlane.Web` with Zoorce layout, AG Grid schedule and execution catalogs, Apache ECharts activity dashboards, date ranges, copy controls, authorization, and SignalR invalidation.
- Added `Mule.DurableActions.Scheduling.Testing` with deterministic time, in-memory storage, due-work draining, time advancement, and occurrence assertions.
- Added an executable EF Core scheduling sample, Scheduling-enabled local Control Plane sample, microbenchmarks, and a two-replica SQLite load harness validated with 1,000 durable tasks without duplicate execution.
- Added focused unit, integration, concurrency, race, UI, and functional tests while retaining the repository's aggregate line and branch coverage gate.

## [v3.0.0] - 2026-11-14

### Added

- Added the transport-neutral Mule Control Plane contract package with typed service, environment, instance, and contract identifiers; versioned lifecycle envelopes; heartbeats; command leases; dispatch tokens; and extensibility contracts.
- Added a runtime agent with a durable local journal, batched event delivery, startup recovery, heartbeats, durable command receipts, reconnect handling, and built-in cancel and replay commands.
- Added an atomic EF Core agent journal that records lifecycle events through a `SaveChangesInterceptor` in the same transaction as durable action state without requiring application `DbContext` modifications.
- Added local in-process and persistent duplex gRPC transports that share the same ingestion and command model.
- Added a central server with idempotent event ingestion, action and activity projections, runtime presence, query services, replica-safe command leases, and stale-result rejection.
- Added provider-agnostic EF Core server storage with host customization hooks for events, actions, agents, commands, and activity entities.
- Added a Zoorce Control Plane UI with AG Grid catalogs, Apache ECharts dashboards, SignalR invalidation, action history, and authorized cancel and replay operations.
- Added runtime command authorization, custom command handlers, flexible gRPC credentials and channel construction, and configurable web view/execute policies.
- Added local, central server, and remote runtime samples covering both supported deployment topologies.
- Added generated Control Plane architecture artwork and complete public API, topology, security, storage, replica, and operations documentation.
- Added unit, integration, end-to-end, concurrency, restart, SQLite, gRPC, UI, and coverage enforcement tests with at least 99% aggregate line and branch coverage.

## [v2.4.0] - 2026-11-19

### Added

- Added typed execution keys and candidate-first scheduling so contended actions do not occupy executor capacity while unrelated keys continue in parallel.
- Added cooperative action deferral through `MuleActionContext.DeferUntil(...)`, preserving the durable action identity without consuming the retry budget.
- Added persisted pending and deferral reasons, due-time recovery, and diagnostics for ready, deferred, contended, omitted, and recovered work.
- Added token-aware execution and state-projection contracts for durable providers, with implementations for InMemory, EF Core, Redis, and both FastLane providers.

### Changed

- Changed foreground activation to use a nonblocking in-memory dispatch attempt and fall back to durable recovery when the dispatch queue is full.
- Changed recovery to read candidates in batches before claiming them, rotate around contended execution keys, and wake when a key becomes available.
- Changed FastLane flushing to project complete versioned action state in order, with expiring ownership tokens for replica-safe retries.

### Fixed

- Fixed FastLane insert-versus-terminal races where completion, failure, cancellation, retry, or deferral could reach durable storage before the original intent.
- Fixed stale Redis FastLane flush owners being able to acknowledge or release a newer replica's reservation.

## [v2.3.2] - 2026-11-03

### Fixed

- Stabilized EF Core hosted-service integration coverage by waiting for the durable completion state under constrained runners.

## [v2.3.1] - 2026-11-03

### Fixed

- Fixed Redis FastLane coordination so stale lock and flush operations cannot overwrite newer durable action state.

## [v2.3.0] - 2026-11-03

### Added

- Added `Mule.DurableActions.Redis` as an authoritative Redis storage provider that operates without EF Core or another database.
- Added atomic Redis state transitions for batch enqueue, deduplication, claims, retries, completion, cancellation, replay materialization, cleanup, and diagnostics.
- Added startup recovery and lease reclamation for multi-replica Redis-only deployments.
- Added flexible Redis connection setup through connection strings, `ConfigurationOptions`, or an application-owned `IConnectionMultiplexer` factory.
- Added optional replica acknowledgement through Redis `WAIT`, explicit ambient transaction handling, and keyspace schema validation.
- Added a Redis-only executable sample and production guidance for persistence, eviction, replication, connection ownership, and Redis Cluster hash slots.
- Added focused unit, integration, concurrency, restart recovery, and 1,000-action batch coverage for .NET 8, .NET 9, and .NET 10.

## [v2.2.0] - 2026-10-24

### Added

- Added `IMuleCancellationService` for durable, idempotent cancellation of pending actions and scheduled replays by action ULID.
- Added replica-safe cancellation transitions for InMemory and EF Core storage, including optimistic concurrency against worker claims.
- Added atomic FastLane cancellation for in-process and Redis buffers with ordered durable terminal flushing.
- Added `Cancelled` action and replay states, cancellation timestamps, and cancelled action diagnostics.
- Added focused unit, SQLite, Redis, and SQL Server coverage for cancellation outcomes, idempotency, replay cancellation, and claim races.

## [v2.1.0] - 2026-10-20

### Added

- Added `IMuleReplayService` for idempotently scheduling manual replays of failed durable actions.
- Added durable two-stage replay scheduling with a reserved action ULID, recoverable materialization, and reconciliation after partial writes.
- Added linear replay lineage through root, parent, and sequence metadata, with opt-in parallel replay branches.
- Added batch replay workers with scheduled or polling recovery, configurable concurrency, leases, retry delay, and startup recovery.
- Added replica-safe in-memory and provider-agnostic EF Core replay storage implementations.
- Added chainable EF replay model customization through `ConfigureReplays(...)`.
- Added replay counters to `IMuleDiagnostics` for accepted, materialized, idempotent, rejected, retried, and failed replay operations.
- Added `IMuleTestHarness` replay helpers and an executable manual replay sample.
- Added focused unit and integration coverage for idempotency, crash recovery, optimistic concurrency, replica coordination, FastLane compatibility, SQLite, and SQL Server.

## [v2.0.0] - 2026-10-14

### Added

- Added `Ulid` as the durable action id type returned by `IMuleClient`, exposed by `MuleActionContext<TPayload>`, and stored by all Mule providers.
- Added `DurableAction.ConcurrencyToken` as a ULID-backed EF Core concurrency token for replica-safe action locking.
- Added chainable EF Core model customization through `UseEntityFrameworkCore<TDbContext>(ef => ef.ConfigureActions(...))`.
- Added provider-agnostic EF Core storage paths that avoid raw SQL, provider checks, and SQL Server-only model defaults.
- Added portable EF query fallbacks for providers that cannot translate every `DateTimeOffset` comparison.
- Added focused tests for ULID parsing, JSON roundtrips, EF model customization, concurrency token updates, and portable cleanup batching.
- Added README badges and a generated README hero image.

### Changed

- Changed durable action ids from `Guid` to `Ulid`.
- Changed EF Core defaults to avoid SQL Server-specific table, index filter, and direct SQL assumptions.
- Changed EF Core deduplication strictness to be host-configurable for provider-specific unique constraints.

## [v1.5.0] - 2026-09-24

### Added

- Added flexible FastLane Redis connection setup with `ConfigurationOptions` and `ConnectionFactory` support.
- Added `DisposeConnection` so applications can control ownership when supplying a shared `IConnectionMultiplexer`.
- Added README documentation for advanced Redis connection setup without requiring Mule to know how Redis authenticates.
- Added a visible nice-to-have document for future Mule extension points.
- Added Redis integration coverage for `ConfigurationOptions` and externally supplied connection factories.

### Fixed

- Fixed FastLane durable flush recovery when an intent already exists in durable storage but Redis has not yet marked it as persisted.
- Fixed duplicate durable inserts by action id for EF Core and in-memory storage providers.

## [v1.4.1] - 2026-08-18

### Fixed

- Fixed FastLane Redis flush coordination so multiple replicas cannot flush the same intent or terminal state concurrently.
- Fixed FastLane Redis terminal flush ordering so completed states are not persisted before the durable intent exists.
- Fixed completed action cleanup queries for SQL Server ordered batch deletion and non-SQL Server DateTimeOffset filtering.

## [v1.4.0] - 2026-08-18

### Added

- Added a bounded lane action executor that separates reading/claiming from action execution.
- Added `ExecutionQueueCapacity` globally and per lane for claimed actions waiting on execution slots.
- Added executor diagnostics for claimed actions, waiting execution count, executing count, saturation, and oldest waiting execution age by lane.
- Added integration coverage for non-blocking queue readers, real `MaxDegreeOfParallelism` enforcement, recovery through the executor, and bounded executor backpressure.
- Added `MuleIntent` and `IMuleClient.EnqueueManyAsync(...)` for registering multiple durable intents with a single client call.
- Added batch storage insertion support for Mule storage providers.
- Added SQL Server integration coverage for batch enqueue, direct completion updates, and batch cleanup deletes.
- Added `Mule.DurableActions.FastLane.InMemory`, an optional in-process buffer that acknowledges enqueue after buffer write and flushes intents and terminal states to durable storage in batches.
- Added `Mule.DurableActions.FastLane.Redis`, an optional Redis-backed FastLane buffer for multi-replica high-throughput workloads.
- Added `IMuleDurableStorage` so optional buffering providers can decorate active storage without losing access to the final durable provider.
- Added `IMuleBatchTerminalStorage` so durable providers can persist terminal state transitions in batches.
- Added FastLane InMemory integration coverage for buffered execution and ordered intent-before-terminal durable flushes.
- Added optional Redis integration coverage for buffered execution and ordered durable flushes.

### Changed

- Changed immediate dispatch and recovery workers to lock/claim actions, enqueue them into the lane executor, and continue admitting work instead of executing actions inline.
- Changed `WorkerCount` semantics to represent readers/claimers per lane while `MaxDegreeOfParallelism` controls actual concurrent execution.
- Changed recovery dispatch to pass claimed actions to the lane executor as a batch.
- Changed SQL Server completion, failure, and cleanup paths to use direct SQL statements instead of loading tracked entities for each operation.
- Changed EF Core indexes to include status-based locked recovery and completed cleanup paths.
- Changed FastLane Redis claim and completion paths to use Lua scripts and batched flush confirmation to reduce Redis round trips.

## [v1.3.0] - 2026-08-16

### Added

- Added weighted fair lane scheduling so priority influences throughput without starving lower-priority lanes.
- Added lane-specific immediate dispatch workers for configured lanes, plus fallback workers for unconfigured lanes.
- Added configurable drain cycles with `MaxDrainBatchesPerCycle`, `MaxDrainActionsPerCycle`, `DrainUntilEmpty`, and `YieldBetweenDrainBatches`.
- Added lane-level drain overrides on `MuleLaneSettings`.
- Added `MuleLaneSettings.Weight` for weighted scheduling.
- Added `ConfigureHighThroughputRuntime()` and `ConfigureLane(...)` registration helpers.
- Added runtime completed-per-minute and failure metrics by lane and action key.
- Added in-memory integration coverage for independent immediate lane workers and drain-until-empty recovery.

### Changed

- Changed immediate dispatch queue draining to use weighted round-robin lane scans instead of strict priority scans.
- Changed recovery cycles to drain configured batches continuously when enabled instead of always claiming a single batch per cycle.

## [v1.2.0] - 2026-08-15

### Added

- Added durable action lanes with lane-level worker, batch, parallelism, retry, and priority settings.
- Added `EnqueueOptions.Lane` and `MuleActionContext.Lane`.
- Added lane-level polling intervals for recovery polling.
- Added lane-level immediate dispatch queue capacity.
- Added concurrent dispatcher workers with configurable maximum parallelism.
- Added extended diagnostics for expired locks, duplicate enqueues, backlog, retries, failures, and latency.
- Added `StartedOnUtc` and `TerminalOnUtc` tracking for latency diagnostics.
- Added `MuleRetryPolicy` with fixed, linear, and exponential backoff plus max delay and jitter.
- Added runtime metrics for completed actions, failed actions, ignored duplicates, and recent throughput.
- Added SQL Server upgrade script for the v1.2.0 storage changes.
- Added optional SQL Server integration tests for concurrent deduplication and replica-style atomic claims.
- Added high-volume in-memory dispatcher stress coverage.

### Changed

- Changed pending recovery to claim and lock batches atomically before execution.
- Changed the in-memory dispatch queue to support multiple concurrent readers.
- Changed immediate dispatch queues to be isolated per lane and drained by lane priority.
- Changed duplicate enqueues to return the existing durable action id when a deduplication match is found.
- Changed EF Core storage to use a unique deduplication index for `ActionKey` and `DeduplicationKey`.
- Changed SQL Server batch claims to use an ordered CTE with `UPDLOCK`, `READPAST`, `ROWLOCK`, and `OUTPUT INSERTED`.
- Changed lane priority handling so higher-priority lanes claim work before lower-priority lanes.

## [v1.1.1] - 2026-08-09

### Added

- Added `Mule.DurableActions.Testing` package with an in-memory Mule test harness.
- Added testing sample project showing `UseTesting()` and `IMuleTestHarness`.

## [v1.1.0] - 2026-08-09

### Added

- Added chainable provider configuration through the Mule registration builder.
- Added scheduled recovery mode for retrying pending work without constant storage polling.
- Added configurable cleanup modes: disabled, polling, and scheduled.
- Added automatic EF Core model integration through `UseEntityFrameworkCore<TDbContext>()`.

### Changed

- Changed EF Core locking to use atomic conditional claims for safer execution across multiple service replicas.
- Updated documentation and sample code to use the chainable Mule configuration style.

## [v1.0.1] - 2026-08-08

### Fixed

- Fixed release automation so the merged `main` build is validated before publishing NuGet packages.

## [v1.0.0] - 2026-08-08

### Added

- Added `Mule.DurableActions` core package with `ActionKey`, `IMuleClient`, `IMuleAction<TPayload>`, `MuleActionContext<TPayload>`, and durable action execution contracts.
- Added `[MuleAction]` attribute and assembly discovery through `AddActionsFromAssembly(...)` and `AddActionsFromAssemblyContaining<TMarker>()`.
- Added hosted background dispatcher with immediate dispatch, polling recovery, lock timeout recovery, retries, failed state, completed state, and cleanup.
- Added JSON payload serialization through `IMuleSerializer` and `JsonMuleSerializer`.
- Added enqueue metadata support through `EnqueueOptions`, including correlation ID, deduplication key, and metadata.
- Added diagnostics contracts through `IMuleDiagnostics` and `MuleDiagnosticsSnapshot`.
- Added `Mule.DurableActions.InMemory` provider with process-local storage and `IInMemoryMule` inspection support.
- Added `Mule.DurableActions.EntityFrameworkCore` provider with `MuleDbContext`, `UseEntityFrameworkMule(...)`, and `UseMuleModel()`.
- Added embedded NuGet package icon.
- Added basic sample application showing action discovery, in-memory storage, enqueue, background execution, and completed status inspection.
