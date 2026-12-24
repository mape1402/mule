# Mule

[![Build](https://github.com/mape1402/mule/actions/workflows/library-verification.yml/badge.svg)](https://github.com/mape1402/mule/actions/workflows/library-verification.yml)
[![NuGet](https://img.shields.io/nuget/v/Mule.DurableActions.svg)](https://www.nuget.org/packages/Mule.DurableActions)
[![Downloads](https://img.shields.io/nuget/dt/Mule.DurableActions.svg)](https://www.nuget.org/packages/Mule.DurableActions)
![Coverage](https://img.shields.io/badge/coverage-100%25-brightgreen)
![License](https://img.shields.io/github/license/mape1402/mule.svg)

![Mule modular durable execution platform](assets/readme-platform-v4.png)

Mule is a .NET library for durable, resilient action execution.

Your application records an intent in the foreground. Mule stores that intent, then a background dispatcher executes the matching action with locking, retries, recovery, cleanup, and diagnostics.

Mule provides **at-least-once execution**. Actions should be idempotent, or you should use deduplication keys for operations that cannot safely run twice.

## Packages

```bash
dotnet add package Mule.DurableActions
dotnet add package Mule.DurableActions.InMemory
dotnet add package Mule.DurableActions.EntityFrameworkCore
dotnet add package Mule.DurableActions.Redis
dotnet add package Mule.DurableActions.FastLane.InMemory
dotnet add package Mule.DurableActions.FastLane.Redis
dotnet add package Mule.DurableActions.CrowCast
dotnet add package CrowCast.Akka
dotnet add package Mule.DurableActions.Testing

# Optional runtime capabilities.
dotnet add package Mule.DurableActions.Governance
dotnet add package Mule.DurableActions.Payloads
dotnet add package Mule.DurableActions.OpenTelemetry
dotnet add package Mule.DurableActions.MultiTenancy
dotnet add package Mule.DurableActions.MultiTenancy.Scheduling
dotnet add package Mule.DurableActions.Results
dotnet add package Mule.DurableActions.Results.EntityFrameworkCore
dotnet add package Mule.DurableActions.ExecutionPlans
dotnet add package Mule.DurableActions.ExecutionPlans.EntityFrameworkCore

# Durable task scheduling is optional.
dotnet add package Mule.DurableActions.Scheduling
dotnet add package Mule.DurableActions.Scheduling.EntityFrameworkCore
dotnet add package Mule.DurableActions.Scheduling.Testing

# Control Plane packages are optional and composable.
dotnet add package Mule.DurableActions.ControlPlane.Agent
dotnet add package Mule.DurableActions.ControlPlane.Server
dotnet add package Mule.DurableActions.ControlPlane.Storage.EntityFrameworkCore
dotnet add package Mule.DurableActions.ControlPlane.Transport.Local
dotnet add package Mule.DurableActions.ControlPlane.Transport.Grpc
dotnet add package Mule.DurableActions.ControlPlane.Web
dotnet add package Mule.DurableActions.Scheduling.ControlPlane
dotnet add package Mule.DurableActions.Scheduling.ControlPlane.Web
dotnet add package Mule.DurableActions.Governance.ControlPlane
dotnet add package Mule.DurableActions.Governance.ControlPlane.Web
dotnet add package Mule.DurableActions.Recovery.ControlPlane
dotnet add package Mule.DurableActions.Recovery.ControlPlane.Web
dotnet add package Mule.DurableActions.Results.ControlPlane
dotnet add package Mule.DurableActions.Results.ControlPlane.Web
dotnet add package Mule.DurableActions.ExecutionPlans.ControlPlane
dotnet add package Mule.DurableActions.ExecutionPlans.ControlPlane.Web
```

- `Mule.DurableActions`: core API, dispatcher, registration, serialization, and contracts.
- `Mule.DurableActions.InMemory`: in-memory provider for tests, samples, and local experiments.
- `Mule.DurableActions.EntityFrameworkCore`: EF Core provider for durable storage.
- `Mule.DurableActions.Redis`: Redis provider that stores actions, retries, replay schedules, cancellation, cleanup state, and diagnostics without EF Core.
- `Mule.DurableActions.FastLane.InMemory`: optional in-memory buffer that accepts foreground work quickly and flushes durable storage in batches.
- `Mule.DurableActions.FastLane.Redis`: optional Redis-backed buffer for high-throughput, multi-replica foreground work.
- `Mule.DurableActions.CrowCast`: optional reactive recovery signals for saturated queues, retries, deferrals, and failed replicas.
- `Mule.DurableActions.Testing`: test harness helpers for durable action assertions.
- `Mule.DurableActions.Governance`: adaptive concurrency, rate limits, circuit breaking, deadlines, and fair workload policies.
- `Mule.DurableActions.Payloads`: versioned contracts, upcasting, integrity validation, encryption, and external payload storage.
- `Mule.DurableActions.OpenTelemetry`: traces and metrics for enqueue, execution, retries, deferrals, and terminal outcomes.
- `Mule.DurableActions.MultiTenancy`: ambient tenant propagation, authorization, and execution isolation.
- `Mule.DurableActions.MultiTenancy.Scheduling`: tenant propagation for scheduled tasks and recurring schedules.
- `Mule.DurableActions.Results`: durable progress checkpoints and final action results.
- `Mule.DurableActions.Results.EntityFrameworkCore`: provider-neutral EF Core persistence for progress and results.
- `Mule.DurableActions.ExecutionPlans`: durable DAGs that coordinate existing Mule actions by dependency.
- `Mule.DurableActions.ExecutionPlans.EntityFrameworkCore`: provider-neutral EF Core persistence and replica-safe claims for execution plans.
- `Mule.DurableActions.Scheduling`: typed one-time and recurring tasks, cron planning, durable occurrences, and replica-safe coordination.
- `Mule.DurableActions.Scheduling.EntityFrameworkCore`: provider-neutral EF Core storage for schedules and task occurrences.
- `Mule.DurableActions.Scheduling.Testing`: deterministic time and scheduling test harness.
- `Mule.DurableActions.ControlPlane.Abstractions`: transport-neutral events, commands, typed identities, and extension contracts.
- `Mule.DurableActions.ControlPlane.Agent`: runtime journal, event dispatcher, heartbeat, and command execution.
- `Mule.DurableActions.ControlPlane.Agent.EntityFrameworkCore`: atomic lifecycle journal for EF Core runtimes.
- `Mule.DurableActions.ControlPlane.Server`: ingestion, command routing, projections, and query services.
- `Mule.DurableActions.ControlPlane.Storage.EntityFrameworkCore`: provider-agnostic EF Core persistence for the server model.
- `Mule.DurableActions.ControlPlane.Transport.Local`: in-process agent-to-server transport.
- `Mule.DurableActions.ControlPlane.Transport.Grpc`: persistent duplex transport for remote runtimes.
- `Mule.DurableActions.ControlPlane.Web`: Zoorce operations UI with AG Grid, Apache ECharts, and SignalR invalidation.
- `Mule.DurableActions.Scheduling.ControlPlane`: scheduling events, projections, and schedule commands for local or central Control Plane deployments.
- `Mule.DurableActions.Scheduling.ControlPlane.Web`: scheduling dashboard, schedules grid, and execution history inside the existing Control Plane UI.
- `Mule.DurableActions.Governance.ControlPlane`: governance projections, diagnostics, and runtime policy commands.
- `Mule.DurableActions.Governance.ControlPlane.Web`: governance dashboard and policy operations.
- `Mule.DurableActions.Recovery.ControlPlane`: failure analysis, replay previews, and tracked bulk recovery batches.
- `Mule.DurableActions.Recovery.ControlPlane.Web`: interactive recovery workbench.
- `Mule.DurableActions.Results.ControlPlane`: progress and result projections for local or central deployments.
- `Mule.DurableActions.Results.ControlPlane.Web`: action result and progress explorer.
- `Mule.DurableActions.ExecutionPlans.ControlPlane`: execution-plan projections and runtime capability integration.
- `Mule.DurableActions.ExecutionPlans.ControlPlane.Web`: plan catalog and dependency-step inspector.

Package IDs are descriptive, but namespaces stay short:

```csharp
using Mule;
using Mule.Configuration;
using Mule.InMemory;
using Mule.EntityFrameworkCore;
using Mule.Redis;
using Mule.FastLane.InMemory;
using Mule.FastLane.Redis;
using Mule.CrowCast;
using Mule.Testing;
using Mule.Scheduling;
using Mule.Scheduling.Testing;
using Mule.Governance;
using Mule.Payloads;
using Mule.OpenTelemetry;
using Mule.MultiTenancy;
using Mule.Results;
using Mule.ExecutionPlans;
using Mule.ControlPlane;
using Mule.ControlPlane.Agent;
using Mule.ControlPlane.Server;
using Mule.ControlPlane.Storage.EntityFrameworkCore;
using StackExchange.Redis;
```

## Concepts

- **Action key**: a durable, stable identifier for a kind of work.
- **Payload**: the serialized data Mule stores with the intent.
- **Action**: a class that implements `IMuleAction<TPayload>`.
- **Client**: `IMuleClient`, used by foreground code to enqueue work.
- **Storage provider**: InMemory, EF Core, or Redis.
- **Dispatcher**: a hosted background service that locks and executes pending actions.
- **Durable id**: every action id is a `Ulid`, so ids are typed, compact, sortable, and storage-friendly.

Mule stores the action key as a string, but public APIs use `ActionKey` to avoid loose string usage.

## Quick Start

Define a payload:

```csharp
public sealed record SendReceipt(string OrderId, string Email);
```

Define an action. The `[MuleAction]` attribute is the durable key.

```csharp
[MuleAction("receipts.send.v1")]
public sealed class SendReceiptAction : IMuleAction<SendReceipt>
{
    private readonly ReceiptGateway _gateway;

    public SendReceiptAction(ReceiptGateway gateway)
    {
        _gateway = gateway;
    }

    public ValueTask ExecuteAsync(
        MuleActionContext<SendReceipt> context,
        CancellationToken cancellationToken)
    {
        return _gateway.SendAsync(context.Payload, cancellationToken);
    }
}
```

Register Mule once and let it discover actions from an assembly:

```csharp
services.AddSingleton<ReceiptGateway>();

services.AddMule(mule => mule
    .UseInMemory()
    .AddActionsFromAssemblyContaining<SendReceiptAction>());
```

Enqueue work from foreground code:

```csharp
var mule = scope.ServiceProvider.GetRequiredService<IMuleClient>();

await mule.EnqueueAsync(
    ActionKey.From("receipts.send.v1"),
    new SendReceipt("order-1001", "mario@example.com"),
    cancellationToken);
```

Mule persists the intent, queues it for background execution, and retries it if the action fails.

`EnqueueAsync` returns the durable `Ulid` assigned to the action. The same id is exposed in `MuleActionContext<TPayload>.Id`, diagnostics, storage rows, and test harness helpers.

### Batch Enqueue

Use `EnqueueManyAsync` when a foreground workflow needs to register many durable intents at once:

```csharp
var ids = await mule.EnqueueManyAsync([
    MuleIntent.For(
        BillingActionKeys.CapturePayment,
        new CapturePayment("order-1001", 120.00m),
        options =>
        {
            options.Lane = "payments";
            options.DeduplicationKey = "payment-intent-1001";
        }),
    MuleIntent.For(
        ReceiptActionKeys.SendReceipt,
        new SendReceipt("order-1001", "mario@example.com"),
        options => options.CorrelationId = "checkout-1001")
], cancellationToken);
```

`EnqueueManyAsync` stores the intents in one storage save operation where the provider supports it, then notifies Mule to dispatch each accepted action. Each `MuleIntent` carries its own `ActionKey`, payload, lane, correlation id, deduplication key, and metadata.

The returned ids match the input order. If an intent uses a deduplication key and the work already exists, Mule returns the existing durable action id for that item.

## Action Discovery

The recommended registration style is assembly discovery:

```csharp
services.AddMule(mule => mule
    .AddActionsFromAssemblyContaining<SendReceiptAction>());
```

Mule scans the assembly for concrete classes marked with `[MuleAction(...)]`.

Each discovered action must implement exactly one `IMuleAction<TPayload>`:

```csharp
[MuleAction("billing.capture-payment.v1")]
public sealed class CapturePaymentAction : IMuleAction<CapturePayment>
{
    public ValueTask ExecuteAsync(
        MuleActionContext<CapturePayment> context,
        CancellationToken cancellationToken)
    {
        // Execute durable work here.
        return ValueTask.CompletedTask;
    }
}
```

Actions are **not** registered in DI one by one. Mule creates the action with `ActivatorUtilities` when it executes, so constructor dependencies are still resolved from the application service provider.

## Action Keys

Keys should be stable and versioned:

```csharp
public static class BillingActionKeys
{
    public static readonly ActionKey CapturePayment =
        ActionKey.From("billing.capture-payment.v1");
}
```

Use the same value in the attribute:

```csharp
[MuleAction("billing.capture-payment.v1")]
public sealed class CapturePaymentAction : IMuleAction<CapturePayment>
{
    // ...
}
```

There is no implicit conversion from `string` to `ActionKey`. Treat key changes as durable schema changes.

The payload type is not the durable identity. That keeps generic payloads and envelopes such as `Payload<T>` from accidentally changing action identity.

## Enqueue Options

`EnqueueAsync` accepts an optional `EnqueueOptions` callback for values that belong to the durable intent but are not part of the business payload.

Use the payload for data the action needs to do the work. Use options for execution context, traceability, and idempotency:

```csharp
await mule.EnqueueAsync(
    BillingActionKeys.CapturePayment,
    new CapturePayment(orderId, amount),
    options =>
    {
        options.Lane = "payments";
        options.CorrelationId = correlationId;
        options.DeduplicationKey = orderId;
        options.Metadata["source"] = "checkout";
    },
    cancellationToken);
```

### Lane

Use `Lane` to place work in a logical partition. Lanes let slow or low-priority work run with different worker counts, batch sizes, retry settings, and parallelism than critical work.

If no lane is provided, Mule uses `default`.

The lane is stored with the durable action and is available through `MuleActionContext<TPayload>`:

```csharp
logger.LogInformation("Executing {ActionKey} on lane {Lane}.", context.Key, context.Lane);
```

### CorrelationId

Use `CorrelationId` to connect a durable action with the request, command, message, job, or workflow that produced it.

It is stored with the action and exposed to the handler through `MuleActionContext<TPayload>`:

```csharp
public ValueTask ExecuteAsync(
    MuleActionContext<CapturePayment> context,
    CancellationToken cancellationToken)
{
    logger.LogInformation(
        "Capturing payment for correlation {CorrelationId}.",
        context.CorrelationId);

    return gateway.CaptureAsync(context.Payload, cancellationToken);
}
```

Good correlation IDs are values you already use in logs or tracing, such as a request id, order id, command id, distributed trace id, or upstream message id.

### Distributed tracing

When `Activity.Current` contains a W3C trace context, Mule captures its `traceparent` and optional `tracestate` automatically when the action is enqueued. The trace survives durable storage, retries, and Control Plane delivery without requiring trace identifiers in the business payload.

Producers that receive an `ActivityContext` outside the current execution flow can provide the strongly typed context explicitly:

```csharp
await mule.EnqueueAsync(
    BillingActionKeys.CapturePayment,
    new CapturePayment(orderId, amount),
    options => options.TraceContext = upstreamActivityContext,
    cancellationToken);
```

Handlers can read the propagated context through `MuleActionContext<TPayload>.TraceContext` or its `TraceId` convenience property:

```csharp
logger.LogInformation(
    "Executing durable action {ActionId} on trace {TraceId}.",
    context.Id,
    context.TraceId);
```

`TraceContext` is optional. Actions enqueued without an active or explicitly supplied W3C context continue to work and expose a null trace context.

### DeduplicationKey

Use `DeduplicationKey` when the same logical action could be enqueued more than once and should only have one durable intent for the same `ActionKey`.

Mule checks duplicates by the pair:

```text
ActionKey + DeduplicationKey
```

That means the same deduplication key can be reused safely by different action types, but two enqueues with the same action key and deduplication key represent the same logical work.

Common examples:

- Use an order id when sending a receipt.
- Use a payment intent id when capturing a payment.
- Use an external event id when reacting to a webhook.
- Use a command id when retrying a submitted command from the foreground.

The deduplication key should be stable and domain-owned. Avoid timestamps, random values, or generated ids when the goal is to prevent duplicate work.

Storage providers check deduplication at write time. When a duplicate is detected, Mule treats the enqueue as an idempotent success and keeps the existing durable action.

For EF Core under multiple replicas, add a provider-specific unique constraint or index for the pair `ActionKey + DeduplicationKey` when strict duplicate prevention is required. Mule keeps the default model provider-agnostic, so it does not add SQL Server-only filtered indexes by default.

When the duplicate already exists, `EnqueueAsync` returns the existing action id instead of the transient id from the ignored enqueue attempt. This lets callers safely correlate follow-up work with the durable row that Mule will execute.

### Metadata

Use `Metadata` for small string values that help with diagnostics, routing, filtering, or audit.

Metadata is stored as part of the durable action and is available inside the handler:

```csharp
public ValueTask ExecuteAsync(
    MuleActionContext<CapturePayment> context,
    CancellationToken cancellationToken)
{
    var source = context.Metadata.TryGetValue("source", out var value)
        ? value
        : "unknown";

    logger.LogInformation("Capture payment source: {Source}.", source);

    return gateway.CaptureAsync(context.Payload, cancellationToken);
}
```

Keep metadata compact. If the handler needs structured business data, put that data in the payload instead.

`EnqueueAsync` does not require the handler to be present in the producer process. Producer-only services can record intents while worker services discover and execute the actions.

## Storage Providers

### InMemory

Use InMemory for tests and samples:

```csharp
services.AddMule(mule => mule
    .UseInMemory()
    .AddActionsFromAssemblyContaining<SendReceiptAction>());
```

The provider is process-local and non-durable. It exposes `IInMemoryMule` for assertions:

```csharp
var store = provider.GetRequiredService<IInMemoryMule>();
var action = Assert.Single(store.Actions);
```

### Entity Framework Core

Use EF Core for durable storage. Mule is provider-agnostic: it uses EF APIs, optimistic concurrency, and model conventions instead of SQL Server-specific commands.

```csharp
services.AddDbContext<AppDbContext>(options =>
    options.UseSqlServer(connectionString));

services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>()
    .AddActionsFromAssemblyContaining<SendReceiptAction>());
```

For SQLite:

```csharp
services.AddDbContext<AppDbContext>(options =>
    options.UseSqlite("Data Source=mule.db"));
```

Mule adds its table to the application `DbContext` model automatically. Create the schema with migrations, or call `EnsureCreated()` in simple apps:

```csharp
using var scope = app.Services.CreateScope();
var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
await db.Database.EnsureCreatedAsync();
```

`UseEntityFrameworkMule(...)` and `MuleDbContext` remain available for standalone storage, but `UseEntityFrameworkCore<TDbContext>()` is the recommended integration for applications that already have a DbContext.

Mule's default EF model is intentionally portable. It configures `DurableAction.Id` and `DurableAction.ConcurrencyToken` as `Ulid` values stored as 26-character strings, marks the concurrency token for optimistic concurrency, and applies conservative lengths to common string fields.

#### Upgrading To 2.4.0

Mule 2.4.0 adds persisted scheduling metadata for keyed scheduling and cooperative deferral. Existing EF hosts must add a migration for `DurableAction.PendingReason` (required integer, default `0`) and `DurableAction.DeferralReasonCode` (nullable string, maximum 128 characters). The model also adds an index over `Status`, `PendingReason`, and `NextAttemptOnUtc`; let the configured EF provider generate its native migration instead of writing provider-specific SQL in Mule.

Customize the Mule entity from the Mule registration chain when your provider or host needs different storage details:

```csharp
services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>(ef => ef
        .ConfigureActions(entity =>
        {
            entity.Property(x => x.PayloadType).HasMaxLength(256);
            entity.Property(x => x.Payload).HasColumnType("jsonb");
            entity.Property(x => x.CorrelationId).HasMaxLength(64);
        })
        .ConfigureReplays(entity =>
        {
            entity.ToTable("MuleReplays");
            entity.Property(x => x.RequestedBy).HasMaxLength(128);
            entity.Property(x => x.Reason).HasMaxLength(512);
        }))
    .AddActionsFromAssemblyContaining<SendReceiptAction>());
```

For standalone storage:

```csharp
services.UseEntityFrameworkMule(
    options => options.UseSqlite("Data Source=mule.db"),
    ef => ef.ConfigureActions(entity =>
    {
        entity.Property(x => x.DeduplicationKey).HasMaxLength(128);
    }));
```

Provider-specific constraints belong in the host configuration. For example, SQL Server apps that need strict multi-replica deduplication can add a filtered unique index:

```csharp
services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>(ef => ef
        .ConfigureActions(entity =>
        {
            entity.ToTable("MuleActions");
            entity.HasIndex(x => new { x.Key, x.DeduplicationKey })
                .IsUnique()
                .HasFilter("[DeduplicationKey] IS NOT NULL");
        })));
```

The EF provider does not require you to add `DbSet<DurableAction>` or edit `OnModelCreating` manually. Mule attaches its model through the DbContext options pipeline.

### Redis

Use `Mule.DurableActions.Redis` when Redis itself should be Mule's authoritative storage. This mode does not require EF Core or another database:

```csharp
services.AddMule(mule => mule
    .UseRedis(options =>
    {
        options.ConnectionString = redisConnectionString;
        options.KeyPrefix = "checkout";
        options.WriteBatchSize = 500;
    })
    .AddActionsFromAssemblyContaining<SendReceiptAction>());
```

The provider stores pending and terminal actions, retry schedules, leases, deduplication keys, replay schedules, cancellation state, cleanup indices, and diagnostics in Redis. Claims and state transitions use atomic Lua scripts, so multiple application replicas can dispatch, retry, replay, cancel, and clean the same logical workload without a process-local coordinator.

Mule checks the durable indices when the application starts. Pending actions and expired leases are therefore recovered after a process restart just as they are with the EF provider. No polling of another database is involved.

Connection setup follows the same flexible model as FastLane Redis. Resolution order is `ConnectionFactory`, `ConfigurationOptions`, then `ConnectionString`:

```csharp
services.AddSingleton<IConnectionMultiplexer>(serviceProvider =>
{
    // Authentication, certificates, managed identity, and token refresh belong here.
    return ConnectionMultiplexer.Connect(redisConfiguration);
});

services.AddMule(mule => mule
    .UseRedis(options =>
    {
        options.ConnectionFactory = (serviceProvider, cancellationToken) =>
            ValueTask.FromResult(serviceProvider.GetRequiredService<IConnectionMultiplexer>());
        options.DisposeConnection = false;
        options.KeyPrefix = "checkout";
    })
    .AddActionsFromAssemblyContaining<SendReceiptAction>());
```

`DisposeConnection` defaults to `true` for connections Mule creates and `false` for a connection returned by `ConnectionFactory`. Set it explicitly when ownership differs. `Database` selects the logical Redis database, and `KeyPrefix` isolates an application's data. Every key for one prefix shares a Redis Cluster hash slot so each state transition remains atomic; use different prefixes for independently sharded workloads.

The Redis-specific options are:

| Option | Default | Purpose |
| --- | --- | --- |
| `ConnectionString` | `localhost:6379` | Simple StackExchange.Redis connection string. |
| `ConfigurationOptions` | `null` | Full StackExchange.Redis configuration. |
| `ConnectionFactory` | `null` | Application-owned connection creation and authentication. |
| `DisposeConnection` | inferred | Controls whether Mule disposes the multiplexer. |
| `KeyPrefix` | `mule` | Isolates the keyspace and Redis Cluster hash slot. |
| `Database` | `-1` | Redis logical database selected by StackExchange.Redis. |
| `WriteBatchSize` | `500` | Maximum actions written or completed by one storage batch. |
| `MinimumReplicaAcknowledgements` | `0` | Number of replicas that must acknowledge a write through Redis `WAIT`. |
| `ReplicaAcknowledgementTimeout` | `1 second` | Maximum wait for replica acknowledgements. |
| `AmbientTransactions` | `Reject` | Rejects or explicitly allows writes inside `TransactionScope`. |

Redis cannot participate atomically in a database `TransactionScope`. Mule rejects ambient transactions by default rather than creating a false atomicity guarantee. Set `AmbientTransactions = RedisAmbientTransactionMode.Immediate` only when the Redis intent is intentionally independent from the surrounding transaction.

Redis-only operation is as durable as the Redis deployment behind it. For production durable actions:

- Enable AOF, or use an RDB/AOF strategy whose possible loss window your workload accepts.
- Use a non-evicting policy such as `noeviction`; evicting Mule keys can lose actions or indices.
- Configure replication and failover for the required availability level.
- Set `MinimumReplicaAcknowledgements` when the producer must fail if too few replicas observe a write. Redis `WAIT` improves replica acknowledgement but does not replace disk persistence.
- Monitor Redis memory, persistence errors, replication health, and Mule diagnostics.

`Mule.DurableActions.Redis` can be used directly for the simplest Redis-only path. `Mule.DurableActions.FastLane.Redis` remains a separate optional front buffer; it is mainly useful when another provider, such as EF Core, is the authoritative store.

### FastLane InMemory

FastLane InMemory is an optional buffer for high-throughput producers:

```csharp
services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>()
    .UseFastLaneInMemory(options =>
    {
        options.IntentFlushSize = 500;
        options.FlushInterval = TimeSpan.FromMilliseconds(50);
    })
    .AddActionsFromAssemblyContaining<SendReceiptAction>());
```

With FastLane InMemory, `EnqueueAsync` and `EnqueueManyAsync` acknowledge after the intent is accepted by the in-process buffer. Mule can execute that buffered work immediately, while a background flusher projects the latest versioned action state to durable storage in batches. A completion, failure, cancellation, retry, or deferral cannot overtake the original insert: the projection carries the durable concurrency token and either inserts the action or advances exactly the expected version.

This mode is faster than direct EF Core writes, but it is intentionally less durable. If the process exits before a flush, buffered intents or terminal updates that have not reached the durable provider can be lost. Use it when the producer can tolerate that window.

### FastLane Redis

FastLane Redis is an optional shared buffer for high-throughput services running with multiple replicas:

```csharp
services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>()
    .UseFastLaneRedis(options =>
    {
        options.ConnectionString = redisConnectionString;
        options.KeyPrefix = "checkout";
        options.IntentFlushSize = 1_000;
        options.FlushInterval = TimeSpan.FromMilliseconds(25);
        options.LeaseDuration = TimeSpan.FromMinutes(2);
        options.FlushClaimTimeout = TimeSpan.FromMinutes(1);
        options.DeduplicationRetention = TimeSpan.FromDays(7);
    })
    .AddActionsFromAssemblyContaining<SendReceiptAction>());
```

With FastLane Redis, foreground enqueue writes to Redis first and returns without waiting for an EF Core insert. Mule workers can claim buffered work from Redis immediately, using per-action Redis leases so multiple replicas do not execute the same buffered intent at the same time. A background flusher projects the complete versioned state to durable storage, so execution is allowed to finish before the first SQL batch without creating an insert-versus-completion race.

Redis connection setup is intentionally flexible. For simple deployments, keep using `ConnectionString`. For advanced deployments, provide `ConfigurationOptions` or a factory that returns an `IConnectionMultiplexer` created by the application:

```csharp
services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>()
    .UseFastLaneRedis(options =>
    {
        options.ConfigurationOptions = new ConfigurationOptions
        {
            EndPoints = { "redis.example.net:6380" },
            Ssl = true,
            AbortOnConnectFail = false
        };
        options.KeyPrefix = "checkout";
    })
    .AddActionsFromAssemblyContaining<SendReceiptAction>());
```

```csharp
services.AddSingleton<IConnectionMultiplexer>(serviceProvider =>
{
    // The application owns connection creation and authentication here.
    // This can use certificates, managed identity, token refresh, or any custom setup.
    return ConnectionMultiplexer.Connect(redisConfiguration);
});

services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>()
    .UseFastLaneRedis(options =>
    {
        options.ConnectionFactory = (serviceProvider, cancellationToken) =>
            ValueTask.FromResult(serviceProvider.GetRequiredService<IConnectionMultiplexer>());
        options.DisposeConnection = false;
        options.KeyPrefix = "checkout";
    })
    .AddActionsFromAssemblyContaining<SendReceiptAction>());
```

When multiple connection options are provided, Mule resolves Redis in this order: `ConnectionFactory`, `ConfigurationOptions`, then `ConnectionString`. Mule disposes internally-created connections by default. When using a shared connection from DI, set `DisposeConnection = false` so the application keeps ownership.

Flush batches are claimed in Redis before durable storage is touched. Every claim has a unique ownership token and an expiration controlled by `FlushClaimTimeout`. Only that owner can acknowledge or release the claim; an expired replica cannot clear a newer replica's reservation. Durable projection is idempotent, so a crash after the database commit but before the Redis acknowledgement is recovered safely.

FastLane requires a durable provider that implements Mule's versioned state projection contract. The built-in EF Core and InMemory providers support it. A custom durable provider must implement `IMuleStateProjectionStorage` before it can be placed behind either FastLane package.

FastLane Redis does not replace its configured durable provider. Treat it as a fast shared front buffer in front of EF Core or another authoritative provider. If Redis is configured with volatile persistence or data is evicted before Mule flushes it, unflushed intents can be lost. Use Redis persistence and memory policies that match the durability window your workload can tolerate. To use Redis itself as the authoritative provider, install `Mule.DurableActions.Redis` and register `UseRedis(...)` instead.

For high-throughput workloads, tune `IntentFlushSize` together with `DispatchBatchSize`, `ExecutionQueueCapacity`, and lane `MaxDegreeOfParallelism`. Larger projection batches reduce durable storage round trips; larger dispatch batches reduce Redis claim overhead. Keep `LeaseDuration` comfortably above the normal execution time for an action so another replica does not reclaim work that is still running.

### Local Stress Results

The following local stress run compares EF Core SQL Server durable storage with FastLane Redis in front of SQL Server. These numbers are environment-specific and should be treated as a relative signal, not a benchmark guarantee.

Test shape: .NET 10, local SQL Server test database, local Redis container, `WorkerCount = 4`, `MaxDegreeOfParallelism = 128`, enqueue batch size `500`, cleanup disabled.

| Scenario | Actions | Total Time | Throughput | Enqueue Time | Duplicates |
| --- | ---: | ---: | ---: | ---: | ---: |
| EF Core SQL Server | 1,000 | 3.72s | 268/s | 1.39s | 0 |
| FastLane Redis + SQL | 1,000 | 1.75s | 569/s | 0.35s | 0 |
| FastLane Redis + SQL | 10,000 | 5.25s | 1,903/s | 1.92s | 0 |
| EF Core SQL Server | 10,000 | 16.90s | 591/s | 10.63s | 0 |
| FastLane Redis + SQL | 20,000 | 10.22s | 1,956/s | 5.63s | 0 |
| FastLane Redis + SQL | 50,000 | 22.14s | 2,257/s | 14.22s | 0 |
| FastLane Redis + SQL, handler 1ms | 50,000 | 23.46s | 2,130/s | 13.77s | 0 |

## Cancelling Pending Actions

Resolve `IMuleCancellationService` and pass the `Ulid` returned by `EnqueueAsync`:

```csharp
var mule = scope.ServiceProvider.GetRequiredService<IMuleClient>();
var cancellations = scope.ServiceProvider.GetRequiredService<IMuleCancellationService>();

var actionId = await mule.EnqueueAsync(
    BillingActionKeys.CapturePayment,
    new CapturePayment(orderId, amount),
    cancellationToken);

var result = await cancellations.CancelAsync(actionId, cancellationToken);

if (result.IsCancelled)
{
    logger.LogInformation("Action {ActionId} will not execute.", result.ActionId);
}
```

Cancellation is durable and idempotent. It succeeds only while the action is `Pending`, including an action waiting for its next retry. Mule atomically competes cancellation against worker claims, so exactly one transition wins across replicas:

| Outcome | Meaning |
|---|---|
| `Cancelled` | The pending action was moved to its terminal cancelled state. |
| `AlreadyCancelled` | The same action had already been cancelled; the request is an idempotent success. |
| `TooLate` | A worker already claimed the action, or the action is already terminal. |
| `NotFound` | Neither an action nor a scheduled replay uses that action id. |
| `NotSupported` | The configured custom storage provider does not implement cancellation. |

Mule does not interrupt a handler that is already running. A `Locked`, `Completed`, or `Failed` action returns `TooLate`; use cooperative cancellation inside the business operation when in-flight interruption is a domain requirement.

The action remains stored with `DurableActionStatus.Cancelled`, `CancelledOnUtc`, and `TerminalOnUtc` for audit. Normal completed-action cleanup does not remove cancelled actions, and its deduplication key remains reserved.

FastLane InMemory resolves cancel-versus-claim under the buffer lock. FastLane Redis performs the same transition with an atomic Lua operation that checks the action status and lease. Both modes persist `Cancelled` to the durable provider without exposing executable pending work during terminal flushing.

### Cancelling A Scheduled Replay

`MuleReplayResult.ReplayActionId` is reserved as soon as a replay is scheduled. Pass that id to the same cancellation service before the replay worker claims it:

```csharp
var scheduled = await replays.ReplayAsync(failedActionId, request, cancellationToken);
var cancelled = await cancellations.CancelAsync(
    scheduled.ReplayActionId,
    cancellationToken);
```

A successful request changes the schedule to `MuleReplayStatus.Cancelled`, and no replay action is materialized. If the replay worker wins the claim race, cancellation returns `TooLate`. After materialization, the reserved id belongs to the new durable action, so a later cancellation request follows the normal action rules: it succeeds while that action is still `Pending` and returns `TooLate` after it is locked.

EF Core hosts must add a migration for `DurableAction.CancelledOnUtc` and `MuleReplay.CancelledOnUtc`. Mule adds both properties to its provider-agnostic model automatically, and hosts can customize their persistence through the existing `ConfigureActions(...)` and `ConfigureReplays(...)` callbacks.

## Manual Replay

Manual replay schedules a new durable action from a failed action without mutating the original record. This is useful for support tools, administrative APIs, and operational recovery after the dependency or data that caused a terminal failure has been corrected.

Resolve `IMuleReplayService` and supply a caller-owned `RequestId`:

```csharp
var replays = scope.ServiceProvider.GetRequiredService<IMuleReplayService>();
var requestId = Ulid.NewUlid();

var result = await replays.ReplayAsync(failedActionId, new MuleReplayRequest
{
    RequestId = requestId,
    RequestedBy = "support@example.test",
    Reason = "Payment provider incident resolved",
    ScheduleOnUtc = DateTimeOffset.UtcNow.AddMinutes(5),
    Metadata = new Dictionary<string, string>
    {
        ["ticket"] = "INC-1042"
    }
}, cancellationToken);
```

`ReplayAsync` records a durable replay schedule. It does not execute the handler inline. A replay worker later claims the schedule and materializes a new `DurableAction` using an action id reserved when the request is accepted.

The replayed action preserves the original action key, payload, payload type, lane, and correlation id. Request metadata is merged over the original metadata. Mule assigns a replay-specific deduplication key so the new action does not collide with the original intent.

Only actions in `Failed` status are eligible. The original failed action remains unchanged for audit and diagnostics.

### Idempotency And Outcomes

`RequestId` is the idempotency key for the administrative replay request. Store it with the command, ticket, or API request that initiated the replay and reuse it when retrying the same call.

| Outcome | Meaning |
| --- | --- |
| `Scheduled` | A new durable replay schedule was created. |
| `AlreadyScheduled` | The same `RequestId` and request values were already accepted. The existing replay is returned. |
| `NotFound` | The source action does not exist. |
| `NotEligible` | The source action is not in `Failed` status. |
| `RequestConflict` | The `RequestId` already exists with different source or request values. |
| `ReplayAlreadyExists` | The source already has a replay in the same logical branch. |

`MuleReplayResult.ReplayActionId` is stable across idempotent calls. Use `GetReplayAsync(requestId)` to inspect the schedule:

```csharp
var replay = await replays.GetReplayAsync(requestId, cancellationToken);

if (replay?.Status == MuleReplayStatus.Materialized)
{
    logger.LogInformation(
        "Replay {ReplayActionId} was materialized after {Attempts} attempt(s).",
        replay.ReplayActionId,
        replay.MaterializationAttempts);
}
```

`MuleReplayStatus.Scheduled` means the administrative request is durable and waiting to be materialized. `MuleReplayStatus.Materialized` means the new durable action exists and can be dispatched normally.

### Replay Chains And Parallel Branches

By default, Mule allows one replay child per failed action. If that replay later fails, replay the failed child to build a linear history:

```text
original action -> replay 1 -> replay 2
```

`ReplayRootActionId`, `ReplayOfActionId`, and `ReplaySequence` expose that lineage.

Set `AllowParallelReplay = true` only when separate replay attempts for the same failed source are intentional. Each request id then identifies an independent branch. The request id remains idempotent inside that branch.

### Durability And Replicas

Replay uses two durable stages to avoid a race between scheduling and action creation:

1. Mule persists one replay schedule and reserves the future action `Ulid`.
2. A background worker claims schedules in batches and creates the action with that reserved id.

If the process stops between the two writes, startup recovery claims the schedule again. If the action write succeeded but the schedule status update did not, Mule detects the reserved action id and reconciles the schedule instead of creating a duplicate.

EF Core uses unique indexes plus optimistic concurrency for request idempotency, branch idempotency, action reservation, and leases. Multiple replicas can run replay workers concurrently; only the replica that owns the current lease can materialize a schedule. Mule still provides at-least-once action execution, so handlers must remain idempotent.

FastLane does not buffer replay schedules. With FastLane InMemory or Redis enabled, replay scheduling and materialization use the configured durable provider directly so process-local or Redis buffer loss cannot erase an accepted administrative replay.

### Replay Worker Settings

Replay settings are part of the normal chainable Mule configuration:

```csharp
services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>()
    .Configure(settings =>
    {
        settings.Replay.RecoveryMode = MuleRecoveryMode.Scheduled;
        settings.Replay.PollingInterval = TimeSpan.FromSeconds(30);
        settings.Replay.BatchSize = 100;
        settings.Replay.WorkerCount = 8;
        settings.Replay.LockTimeout = TimeSpan.FromMinutes(2);
        settings.Replay.RetryDelay = TimeSpan.FromSeconds(10);
    })
    .AddActionsFromAssemblyContaining<SendReceiptAction>());
```

- `RecoveryMode = Scheduled` scans on startup, then sleeps until a replay is signaled or becomes due.
- `RecoveryMode = Polling` scans every `PollingInterval`, including work inserted by another process that cannot signal this instance.
- `BatchSize` limits schedules claimed per storage read.
- `WorkerCount` controls concurrent materialization inside one process.
- `LockTimeout` makes abandoned claims eligible after a replica stops.
- `RetryDelay` controls recovery after a materialization failure.

The worker claims and materializes batches; it does not process pending schedules one at a time.

## Dispatcher Settings

Configure concurrency, retry, recovery, and locking through `MuleSettings`. Cleanup has a chained policy API described in [Cleanup policies](#cleanup-policies):

```csharp
services.AddMule(mule => mule
    .UseInMemory()
    .Configure(settings =>
    {
        settings.ImmediateDispatch = true;
        settings.RecoveryMode = MuleRecoveryMode.Scheduled;
        settings.DispatchInterval = TimeSpan.FromSeconds(5);
        settings.DispatchBatchSize = 50;
        settings.ExecutionKeyCandidateBatchSize = 256;
        settings.ExecutionKeyContentionDelay = TimeSpan.FromMilliseconds(25);
        settings.MinimumDeferralDelay = TimeSpan.FromMilliseconds(25);
        settings.MaxDrainBatchesPerCycle = 4;
        settings.MaxDrainActionsPerCycle = 1_000;
        settings.DrainUntilEmpty = false;
        settings.YieldBetweenDrainBatches = TimeSpan.FromMilliseconds(1);
        settings.ExecutionQueueCapacity = 10_000;
        settings.WorkerCount = 2;
        settings.MaxDegreeOfParallelism = 8;
        settings.MaxAttempts = 10;
        settings.RetryDelay = TimeSpan.FromSeconds(30);
        settings.LockTimeout = TimeSpan.FromMinutes(5);
        settings.Lanes["payments"] = new MuleLaneSettings
        {
            WorkerCount = 2,
            MaxDegreeOfParallelism = 8,
            DispatchBatchSize = 100,
            DispatchQueueCapacity = 1_000,
            ExecutionQueueCapacity = 5_000,
            PollingInterval = TimeSpan.FromSeconds(2),
            MaxDrainBatchesPerCycle = 8,
            MaxDrainActionsPerCycle = 2_000,
            DrainUntilEmpty = true,
            YieldBetweenDrainBatches = TimeSpan.FromMilliseconds(1),
            RetryPolicy = new MuleRetryPolicy
            {
                MaxAttempts = 12,
                Delay = TimeSpan.FromSeconds(10),
                MaxDelay = TimeSpan.FromMinutes(2),
                Backoff = MuleRetryBackoff.Exponential,
                JitterRatio = 0.10
            },
            Priority = 10,
            Weight = 5
        };

        settings.Lanes["notifications"] = new MuleLaneSettings
        {
            WorkerCount = 1,
            MaxDegreeOfParallelism = 2,
            DispatchBatchSize = 25,
            RetryDelay = TimeSpan.FromMinutes(1)
        };
    })
    .AddActionsFromAssemblyContaining<SendReceiptAction>());
```

`WorkerCount` controls how many readers/claimers admit work for a lane.

`MaxDegreeOfParallelism` controls how many already-claimed actions from the same lane can execute at the same time inside a process.

Readers and claimers do not execute actions inline. They lock or claim durable actions, enqueue them into a bounded lane executor, and immediately continue admitting more work unless the lane executor applies backpressure.

`DispatchBatchSize` controls how many eligible actions a worker claims in one storage operation. Recovery workers claim pending work in batches and dispatch those batches to the lane executor instead of claiming and executing one action at a time.

`MaxDrainBatchesPerCycle` controls how many claim batches a worker can drain from a lane before yielding to the next recovery cycle.

`MaxDrainActionsPerCycle` caps the total actions claimed from a lane in one drain cycle. Use `0` for no action cap.

`DrainUntilEmpty` lets recovery continue claiming from a lane until storage returns no due work or another drain cap is reached.

`YieldBetweenDrainBatches` inserts a small delay between drain batches so high-throughput recovery does not monopolize CPU or storage connections.

`DispatchQueueCapacity` controls the in-memory immediate dispatch queue capacity. Use `0` for an unbounded queue.

Lane-level `DispatchQueueCapacity` lets a busy lane absorb foreground enqueue bursts without letting that lane consume the full process queue. If omitted or set to `0`, the lane uses the global queue capacity.

`ExecutionQueueCapacity` controls the per-lane queue of locked or claimed actions waiting for an execution slot. Use a bounded value for high-volume workloads so memory cannot grow without limit. When the execution queue is saturated, Mule readers wait before taking more durable locks whenever possible.

Lane-level `PollingInterval` controls how often that lane checks durable storage when `RecoveryMode` is `Polling`. If omitted or set to `TimeSpan.Zero`, the lane uses the global `DispatchInterval`.

`LockTimeout` is the lease duration. If a process dies while an action is locked, the action becomes claimable again after the lock expires.

Lane settings override the global worker count, batch size, drain limits, queue capacity, polling interval, parallelism, retry delay, max attempts, priority, and scheduling weight for actions enqueued into that lane.

`RetryPolicy` can be configured globally or per lane. It supports fixed, linear, and exponential backoff, optional max delay, and optional jitter:

```csharp
settings.RetryPolicy = new MuleRetryPolicy
{
    MaxAttempts = 10,
    Delay = TimeSpan.FromSeconds(15),
    MaxDelay = TimeSpan.FromMinutes(5),
    Backoff = MuleRetryBackoff.Exponential,
    JitterRatio = 0.15
};
```

The older `MaxAttempts` and `RetryDelay` settings remain supported. Mule uses them when no `RetryPolicy` is configured.

`Priority` and `Weight` guide lane scheduling. Higher-priority lanes get more opportunities, but Mule uses weighted fair scheduling so lower-priority lanes still receive turns while high-priority lanes have constant backlog.

### Keyed Scheduling

Use `ExecutionKeySelector` when actions that belong to the same logical instance must not execute concurrently. The selector runs before an action consumes an executor slot:

```csharp
services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>()
    .Configure(settings =>
    {
        settings.ExecutionKeySelector = action =>
            string.IsNullOrWhiteSpace(action.CorrelationId)
                ? null
                : ExecutionKey.From($"order:{action.CorrelationId}");
        settings.ExecutionKeyCandidateBatchSize = 256;
        settings.ExecutionKeyContentionDelay = TimeSpan.FromMilliseconds(25);
    })
    .AddActionsFromAssemblyContaining<SendReceiptAction>());
```

Returning `null` leaves an action unconstrained. Returning an `ExecutionKey` serializes that key across all lanes in the current process, while unrelated keys continue in parallel. Mule scans more candidates than it can claim and rotates through contended candidates so one hot key does not starve other keys.

Key coordination is intentionally process-local and is not a distributed mutex between replicas. Durable claim tokens still prevent two replicas from completing the same action, but two different actions with the same execution key can run on different replicas. Use a distributed domain lease when exclusion must span replicas; if that lease is busy, defer the action cooperatively.

### Cooperative Deferral

A handler can return an action to `Pending` without consuming its retry budget:

```csharp
public async ValueTask ExecuteAsync(
    MuleActionContext<CapturePayment> context,
    CancellationToken cancellationToken)
{
    var lease = await paymentLease.TryAcquireAsync(
        context.Payload.PaymentId,
        cancellationToken);

    if (lease is null)
    {
        context.DeferUntil(
            DateTimeOffset.UtcNow.AddSeconds(10),
            DeferralReason.From("payment-lease-busy"));
        return;
    }

    await paymentGateway.CaptureAsync(context.Payload, cancellationToken);
}
```

Deferral preserves the action id, payload, correlation id, metadata, lane, and deduplication key. It records `PendingReason = Deferred`, the typed reason code, and `NextAttemptOnUtc`; it does not increment `Attempts`. A handler exception always follows the normal failure/retry policy, even if the handler requested deferral before throwing. `MinimumDeferralDelay` prevents immediate rescheduling loops.

Completion, failure, and deferral transitions include the claim's `ConcurrencyToken`. If a lease expires and another replica reclaims the action, the stale handler can no longer overwrite the newer owner.

Immediate dispatch starts workers for each configured lane using that lane's `WorkerCount`. Mule also keeps fallback workers for lanes that are used without explicit lane configuration, so simple applications can keep using the `default` lane only.

`ConfigureHighThroughputRuntime()` applies productive generic defaults for durable inbox/outbox-style workloads. `ConfigureLane(...)` is a chainable helper for lane-specific tuning:

```csharp
services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>()
    .ConfigureHighThroughputRuntime()
    .ConfigureLane("responses", lane =>
    {
        lane.Priority = 100;
        lane.Weight = 10;
        lane.WorkerCount = 16;
        lane.MaxDegreeOfParallelism = 128;
        lane.DispatchBatchSize = 500;
        lane.DispatchQueueCapacity = 10_000;
        lane.ExecutionQueueCapacity = 20_000;
        lane.DrainUntilEmpty = true;
    })
    .ConfigureLane("dispatches", lane =>
    {
        lane.Priority = 50;
        lane.Weight = 5;
        lane.WorkerCount = 8;
        lane.MaxDegreeOfParallelism = 64;
    })
    .AddActionsFromAssemblyContaining<SendReceiptAction>());
```

`RecoveryMode` controls how pending work is recovered:

- `Polling`: checks storage every `DispatchInterval`.
- `Scheduled`: checks storage on startup, then wakes when an action is due for retry or when immediate dispatch is disabled and new work is persisted.

Use `Polling` when another process may insert work without notifying the current process, or when you prefer a simple heartbeat. Use `Scheduled` when Mule owns the enqueue path in the current application and you want to avoid storage polling while there is no pending or failed work.

Foreground activation is nonblocking. After persistence, Mule only attempts an in-memory queue write; when that queue is full it records an omitted activation and signals durable recovery instead of delaying the request. Scheduled recovery wakes for the next due retry or deferral, and always scans once on process startup.

### Reactive Replica Recovery With CrowCast

Install `Mule.DurableActions.CrowCast` when replicas share durable storage and should wake each other without constant polling. Add a CrowCast transport such as `CrowCast.Akka`, configure it normally, then pass its builder through the Mule chain:

```csharp
var crowCast = services.AddCrowCast(options =>
{
    options.ClusterName = "checkout";
});

crowCast.UseAkka(options =>
{
    options.HostName = "127.0.0.1";
    options.Port = 4053;
});

services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>()
    .UseCrowCast(crowCast, options =>
    {
        options.StorageNamespace = "checkout-production";
        options.BufferCapacity = 8_192;
        options.BatchSize = 512;
        options.BatchWindow = TimeSpan.FromMilliseconds(10);
    })
    .AddActionsFromAssemblyContaining<SendReceiptAction>());
```

The normal path remains local: a successful immediate dispatch does not publish anything through CrowCast. Mule emits a nonblocking, batched hint only when the local dispatch queue overflows, a retry is scheduled, or a handler defers work. Rendezvous hashing assigns each hint to one alive peer, which then wakes its local recovery worker and claims the action from shared storage in the normal durable batch flow.

CrowCast messages are deliberately not a second source of truth. They contain action ids and scheduling hints, not payloads; lost or duplicated messages cannot change durable state. Storage claims, concurrency tokens, and idempotent handlers retain authority. Every replica scans once at startup, member loss wakes recovery, and `ReconciliationInterval` can enable a periodic coordinator safety scan when the deployment needs an additional backstop.

| Option | Default | Purpose |
| --- | ---: | --- |
| `StorageNamespace` | `default` | Isolates signals from applications sharing one CrowCast cluster. |
| `BufferCapacity` | `8192` | Bounds the local nonblocking signal buffer. A full buffer drops only the hint, never durable work. |
| `BatchSize` | `512` | Maximum hints grouped before member-targeted publication. |
| `BatchWindow` | `10 ms` | Short coalescing window for bursty overflow and retry signals. |
| `NotifyOnQueueOverflow` | `true` | Wakes a peer when immediate dispatch cannot accept a persisted action. |
| `NotifyOnRetry` | `true` | Shares scheduled retry availability with a peer. |
| `NotifyOnDeferral` | `true` | Shares cooperative deferral availability with a peer. |
| `ReconciliationInterval` | disabled | Optional coordinator scan that recovers from missed best-effort hints. |

See [`samples/Mule.Samples.CrowCast`](samples/Mule.Samples.CrowCast) for a two-replica SQLite example that forces spillover. The [`benchmarks`](benchmarks) directory contains both the end-to-end SQL Server load test and the routing microbenchmark.

## Cleanup Policies

Cleanup can retain or remove terminal actions independently by status and lane. Configuration stays on the same `AddMule` chain:

```csharp
services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>()
    .UseCleanup(cleanup => cleanup
        .Scheduled()
        .Every(TimeSpan.FromMinutes(10))
        .WithBatchSize(500)
        .WithMaxBatchesPerCycle(4)
        .YieldBetweenBatches(TimeSpan.FromMilliseconds(10))
        .Retain(DurableActionStatus.Completed, TimeSpan.FromDays(7))
        .Retain(DurableActionStatus.Failed, TimeSpan.FromDays(30))
        .KeepForever(DurableActionStatus.Cancelled)
        .ForLane("payments", lane => lane
            .Every(TimeSpan.FromMinutes(2))
            .WithBatchSize(1_000)
            .Retain(DurableActionStatus.Completed, TimeSpan.FromDays(1))))
    .AddActionsFromAssemblyContaining<CapturePaymentAction>());
```

Only terminal statuses can be cleanup targets: `Completed`, `Failed`, and `Cancelled`. Mule rejects cleanup rules for `Pending` or `Locked` actions.

### Modes

| Mode | Behavior |
| --- | --- |
| `Disabled()` | Keeps all actions. No cleanup worker performs storage reads. |
| `Scheduled()` | Scans once at startup, then sleeps until the oldest eligible partition is due or a terminal transition signals it. This avoids constant polling when no cleanup is pending. |
| `Polling()` | Evaluates configured partitions at their interval. Use this when other processes can write terminal actions without signaling the current replica. |

Each replica may host the cleanup worker. Storage operations are idempotent and concurrency-safe, so replicas can race without double-deleting or failing the worker. Cleanup reads partitions and deletes records in batches; it never walks terminal actions one by one.

### Policy inheritance

Mule resolves each lane/status partition from most specific to least specific:

1. The lane retention configured with `ForLane(...).Retain(...)` or `KeepForever(...)`.
2. The global retention configured with `Retain(...)` or `KeepForever(...)`.
3. For `Completed` only, the legacy `CompletedRetention` value.

Lane values for interval, batch size, maximum batches, and yield also override global values. A status with no retention rule is preserved indefinitely. `KeepForever` is an explicit override and is useful when one lane or status is audit data.

| API | Purpose |
| --- | --- |
| `Every(interval)` | Polling cadence and default wake-up cadence. The value must be positive. |
| `WithBatchSize(size)` | Maximum rows deleted by one storage call. |
| `WithMaxBatchesPerCycle(count)` | Bounds how much one partition can delete before yielding to other work. |
| `YieldBetweenBatches(delay)` | Optional pause between full batches to reduce storage pressure. |
| `Retain(status, duration)` | Deletes terminal actions older than the duration. Zero means eligible immediately. |
| `KeepForever(status)` | Disables deletion for the status at that policy level. |
| `ForLane(name, configure)` | Overrides global settings for one lane. Lane matching is case-insensitive. |

Failed actions with an active scheduled replay are protected from cleanup until that replay is no longer active. This keeps replay materialization from losing its source. Completion, terminal failure, and cancellation signal scheduled cleanup after their durable state is stored.

### Backward compatibility

The existing settings remain supported:

```csharp
services.Configure<MuleSettings>(settings =>
{
    settings.CleanupMode = MuleCleanupMode.Scheduled;
    settings.CleanupInterval = TimeSpan.FromMinutes(10);
    settings.CompletedRetention = TimeSpan.FromDays(1);
    settings.CleanupBatchSize = 500;
});
```

When `UseCleanup(...)` is not called, Mule uses this legacy completed-only flow unchanged. When the chained API is present, it controls the mode and advanced policies; legacy values remain fallbacks for omitted global interval, batch size, and `Completed` retention. Existing `UseCleanup(MuleCleanupMode)` calls also continue to work.

Advanced policies require a storage provider that implements `IMuleCleanupStorage`. Mule's InMemory, EF Core, Redis, FastLane InMemory, and FastLane Redis providers support it. A custom provider that uses advanced cleanup receives a clear startup/runtime error until it implements that capability.

EF Core hosts must add a migration after upgrading. The Mule model adds `TerminalOnUtc` cleanup indexes for `(Status, TerminalOnUtc, Id)` and `(Lane, Status, TerminalOnUtc, Id)`. The host still owns the model and can extend the entity mapping through `MuleEntityFrameworkOptions`; Mule does not replace the application `DbContext`.

Mule uses atomic storage claims and locks so multiple service replicas can run workers at the same time without intentionally executing the same locked action concurrently. Actions should still be idempotent because Mule provides at-least-once execution.

For large workloads, tune `WorkerCount` and `MaxDegreeOfParallelism` independently. Increase `WorkerCount` when storage admission is slow. Increase `MaxDegreeOfParallelism` when handlers are the bottleneck. Use `ExecutionQueueCapacity` to bound claimed work waiting behind slow handlers.

EF Core storage uses optimistic concurrency through `DurableAction.ConcurrencyToken`. When multiple replicas try to lock the same action, one update wins and the others back off without executing that action.

## Adaptive Governance

`Mule.DurableActions.Governance` applies admission policies immediately before handler execution. Policies compose across the default, lane, action, tenant, and resource scopes; the most restrictive active constraint wins without changing durable action identity or retry semantics.

```csharp
services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>()
    .UseGovernance(governance => governance
        .ConfigureDefault(policy =>
        {
            policy.AdaptiveConcurrency = true;
            policy.MinimumConcurrency = 4;
            policy.InitialConcurrency = 16;
            policy.MaximumConcurrency = 64;
            policy.IncreaseEverySuccesses = 50;
        })
        .ForLane("payments", policy =>
        {
            policy.RequestsPerSecond = 500;
            policy.BurstCapacity = 100;
        })
        .ForAction(BillingActionKeys.CapturePayment, policy =>
        {
            policy.CircuitFailureThreshold = 8;
            policy.CircuitBreakDuration = TimeSpan.FromSeconds(30);
        }))
    .AddActionsFromAssemblyContaining<CapturePaymentAction>());
```

`MaxConcurrency` provides a fixed cap. `AdaptiveConcurrency` adjusts within `MinimumConcurrency` and `MaximumConcurrency`. Rate-limited or saturated work is deferred durably with `CapacityRetryDelay`; it does not consume the action retry budget. Circuit rejection follows the same durable deferral path.

Use `IMuleGovernanceDiagnostics.GetSnapshot()` to inspect active permits, limits, tokens, failures, circuit state, and admission counters. `IMuleGovernanceManager` can pause a policy, override its concurrency limit, or reset its circuit. The optional Control Plane module exposes those same operations remotely.

## Durable Payloads

`Mule.DurableActions.Payloads` adds stable payload contracts, schema evolution, integrity hashes, optional encryption, and optional external storage. Action keys remain the durable operation identity; payload contract versions evolve independently.

```csharp
services.AddSingleton<IMulePayloadStore, BlobPayloadStore>();
services.AddSingleton<IMulePayloadProtector>(provider =>
    new MuleAesGcmPayloadProtector(
        currentKeyId: "payload-key-2026-11",
        currentKey: configuration.GetRequiredSection("Mule:PayloadKey").Get<byte[]>()!));

services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>()
    .UsePayloads(payloads => payloads
        .For<CapturePaymentV2>(BillingActionKeys.CapturePayment, schema => schema
            .Contract("billing.capture-payment")
            .CurrentVersion(2)
            .Upcast(1, document =>
            {
                document["currency"] = "MXN";
                return document;
            }))
        .UseExternalStore<BlobPayloadStore>(thresholdBytes: 64 * 1024)
        .ProtectWith(provider => provider.GetRequiredService<IMulePayloadProtector>())))
    .AddActionsFromAssemblyContaining<CapturePaymentAction>());
```

`IMulePayloadStore` lets the host choose blob, object, document, or another content store. Mule persists only its opaque reference after the configured threshold. `IMulePayloadProtector` lets the host own key acquisition and rotation; the built-in AES-GCM protector accepts the current key plus previous keys for reads. Mule validates the content hash before deserialization and applies every registered upcaster in order.

Payload processing is shared by enqueue, replay, and execution plans. A protected, externalized, or versioned payload therefore follows the same pipeline on initial execution and recovery.

## Multi-Tenancy

`Mule.DurableActions.MultiTenancy` captures tenant and optional resource identity at enqueue, restores that context for execution, and invokes an application authorizer on both boundaries.

```csharp
services.AddSingleton<IMuleTenantAuthorizer, BillingTenantAuthorizer>();

services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>()
    .UseMultiTenancy(options =>
    {
        options.RequireTenant = true;
        options.AllowExplicitTenantOverride = false;
        options.PropagateResource = true;
    })
    .UseScheduling(scheduling => scheduling
        .AddTasksFromAssemblyContaining<SettlementTask>())
    .UseMultiTenantScheduling()
    .AddActionsFromAssemblyContaining<CapturePaymentAction>());
```

Create an ambient scope around application work:

```csharp
var tenants = scope.ServiceProvider.GetRequiredService<IMuleTenantContextAccessor>();

using (tenants.BeginScope(new MuleTenantContext(
    TenantKey.From("tenant:north"),
    ResourceKey.From("order:1001"))))
{
    await mule.EnqueueAsync(
        BillingActionKeys.CapturePayment,
        new CapturePayment("order:1001", 120m),
        cancellationToken);
}
```

The context uses `AsyncLocal` propagation and is restored only for the execution scope. `IMuleTenantAuthorizer` receives `Enqueue` or `Execute`, tenant, resource, action key, and action id when available. A denied operation throws `MuleTenantAccessDeniedException`. The scheduling bridge snapshots the same context into one-time and recurring task definitions.

## OpenTelemetry

`Mule.DurableActions.OpenTelemetry` emits activities and metrics through the standard .NET `ActivitySource` and `Meter` APIs. It does not choose an exporter or telemetry backend.

```csharp
services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>()
    .UseOpenTelemetry(options =>
    {
        options.IncludeCorrelationId = true;
        options.IncludeTenant = true;
        options.IncludeResource = true;
        options.RecordExceptionDetails = true;
    })
    .AddActionsFromAssemblyContaining<CapturePaymentAction>());

services.AddOpenTelemetry()
    .WithTracing(tracing => tracing.AddSource(MuleTelemetryNames.ActivitySource))
    .WithMetrics(metrics => metrics.AddMeter(MuleTelemetryNames.Meter));
```

The default source and meter name is `Mule.DurableActions`. Activities preserve the enqueue trace context across durable execution and tag action key, lane, attempt, correlation, tenant, resource, and terminal outcome. Metrics cover enqueue, execution, completion, failure, retries, deferrals, and duration. Configure exporters, sampling, redaction, and resource attributes in the host's OpenTelemetry setup.

## Results And Progress

`Mule.DurableActions.Results` lets a handler publish ordered progress checkpoints and one durable final result without coupling the action contract to a response transport.

```csharp
services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>()
    .UseResults(options =>
    {
        options.IncludePayloadInLifecycleEvents = false;
        options.MaximumLifecyclePayloadLength = 64 * 1024;
    })
    .UseEntityFrameworkResults<AppDbContext>(model =>
    {
        model.ConfigureResults = entity =>
            entity.Property(x => x.ResultType).HasMaxLength(160);
        model.ConfigureProgress = entity =>
            entity.HasIndex(x => new { x.ActionId, x.Sequence }).IsUnique();
    })
    .AddActionsFromAssemblyContaining<ImportCatalogAction>());
```

Report from the action context:

```csharp
await context.ReportProgressAsync(
    new ImportProgress(processed, total),
    options =>
    {
        options.Percent = processed * 100 / total;
        options.Message = $"Imported {processed} of {total}";
    },
    cancellationToken);

await context.SetResultAsync(
    new ImportResult(imported, rejected),
    cancellationToken: cancellationToken);
```

Progress receives a monotonic sequence per action. Final results are idempotently upserted by action id. `IMuleResultsStorage` exposes `GetProgressAsync` and `GetResultAsync` for application reads. The EF package composes its model through Mule's DbContext options interceptor, shares the host transaction, and exposes `ConfigureResults` and `ConfigureProgress`; the application does not modify `OnModelCreating` manually.

## Execution Plans

`Mule.DurableActions.ExecutionPlans` coordinates existing Mule actions as an acyclic dependency graph. It does not introduce another handler model: every step is a normal `ActionKey` plus payload, and execution still uses the configured lanes, retries, governance, payload pipeline, telemetry, results, and storage provider.

```csharp
services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>()
    .UseExecutionPlans(options =>
    {
        options.DispatchBatchSize = 100;
        options.DispatchLockDuration = TimeSpan.FromMinutes(1);
        options.RecoveryInterval = TimeSpan.FromSeconds(30);
    })
    .UseEntityFrameworkExecutionPlans<AppDbContext>(model =>
    {
        model.ConfigurePlans = entity =>
            entity.Property(x => x.CorrelationId).HasMaxLength(128);
        model.ConfigureSteps = entity =>
            entity.Property(x => x.Lane).HasMaxLength(64);
    })
    .AddActionsFromAssemblyContaining<ValidatePaymentAction>());
```

Start a plan with typed plan and step keys:

```csharp
var validate = ExecutionPlanStepKey.From("validate");
var reserve = ExecutionPlanStepKey.From("reserve");
var capture = ExecutionPlanStepKey.From("capture");

var planId = await plans.StartAsync(
    ExecutionPlanKey.From("payments.checkout.v1"),
    plan => plan
        .Step(validate, PaymentActions.Validate, request)
        .Step(reserve, PaymentActions.Reserve, request, validate)
        .Step(
            capture,
            PaymentActions.Capture,
            request,
            options => options.Lane = "payments",
            reserve),
    options =>
    {
        options.CorrelationId = request.OrderId;
        options.Tenant = TenantKey.From(request.Tenant);
        options.Resource = ResourceKey.From(request.OrderId);
        options.FailureMode = MuleExecutionPlanFailureMode.FailPlan;
    },
    cancellationToken);
```

The builder rejects duplicate, missing, or cyclic dependencies before persistence. Ready steps are claimed in batches with leases and optimistic concurrency, so replicas can recover and advance the same plan without intentionally dispatching a step twice. Each step uses a deterministic deduplication key, and startup recovery reconciles already-enqueued actions before claiming more work.

`FailPlan` skips remaining work after a terminal failure. `ContinueIndependentBranches` keeps branches that do not depend on the failed step eligible. `IMuleExecutionPlanClient.GetAsync` returns the durable plan and step snapshot; `CancelAsync` cancels pending steps and requests cancellation for actions already enqueued. Add a migration after enabling EF storage; the host can customize both entity mappings without provider-specific SQL.

## Scheduling

`Mule.DurableActions.Scheduling` adds durable one-time and recurring tasks without replacing the action engine. The scheduler persists a task occurrence, materializes it as an internal Mule action, and delegates locking, lanes, retries, execution, and recovery to the existing Mule runtime.

This split keeps scheduling optional. Hosts that do not install the package retain the same Mule core and storage model.

### Define Tasks

Use `IMuleTask` when no request is required:

```csharp
public sealed class RebuildSearchIndexTask(SearchIndexer indexer) : IMuleTask
{
    public static MuleTaskKey Key => MuleTaskKey.From("search.rebuild-index.v1");

    public ValueTask ExecuteAsync(
        MuleTaskContext context,
        CancellationToken cancellationToken)
        => indexer.RebuildAsync(cancellationToken);
}
```

Use `IMuleTask<TRequest>` when the occurrence must persist input data:

```csharp
public sealed record SettlementRequest(string Currency, int AccountCount);

public sealed class SettlementTask(SettlementService settlements)
    : IMuleTask<SettlementRequest>
{
    public static MuleTaskKey Key => MuleTaskKey.From("billing.settlement.v1");

    public ValueTask ExecuteAsync(
        MuleTaskContext<SettlementRequest> context,
        CancellationToken cancellationToken)
        => settlements.RunAsync(context.Request, cancellationToken);
}
```

Task keys and names are typed values. `MuleTaskKey` identifies the task implementation and should be stable and versioned. `MuleTaskName` identifies a particular one-time occurrence or recurring schedule and is also the idempotency boundary for registration.

Constructor dependencies are resolved when the task executes. Assembly discovery keeps registration compact:

```csharp
services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>()
    .UseScheduling(scheduling => scheduling
        .AddTasksFromAssemblyContaining<SettlementTask>()
        .UseEntityFrameworkCore<AppDbContext>()));
```

### Startup Schedules

For a fixed, request-free schedule, place the schedule on the task:

```csharp
[MuleSchedule(
    "0 2 * * *",
    TimeZone = "America/Mexico_City",
    Lane = "maintenance",
    Misfire = MuleMisfirePolicy.RunOnce,
    Overlap = MuleOverlapPolicy.Queue)]
public sealed class RebuildSearchIndexTask(SearchIndexer indexer) : IMuleTask
{
    public static MuleTaskKey Key => MuleTaskKey.From("search.rebuild-index.v1");

    public ValueTask ExecuteAsync(
        MuleTaskContext context,
        CancellationToken cancellationToken)
        => indexer.RebuildAsync(cancellationToken);
}
```

When cron or request data comes from configuration, register the task and its default schedule through the same builder:

```csharp
services.Configure<SettlementSchedule>(
    configuration.GetSection("Scheduling:Settlement"));

services.AddMule(mule => mule.UseScheduling(scheduling => scheduling
    .AddTask<SettlementTask, SettlementRequest>(
        MuleTaskName.From("billing.settlement.daily"),
        services => new SettlementRequest(
            services.GetRequiredService<IOptions<SettlementSchedule>>().Value.Currency,
            500),
        (services, schedule) =>
        {
            var settings = services
                .GetRequiredService<IOptions<SettlementSchedule>>().Value;
            schedule.Cron = settings.Cron;
            schedule.TimeZone = settings.TimeZone;
            schedule.Lane = "settlements";
        })));
```

Default registrations are upserted at startup. Re-registering the same name updates the definition while preserving its durable identity, revision, and occurrence count. A name cannot be reassigned to a different task key.

### Runtime API

`IMuleTaskScheduler` supports the four one-time forms and the same four forms for recurring schedules:

```csharp
await scheduler.EnqueueAsync<RebuildSearchIndexTask>(name, options);
await scheduler.EnqueueAsync<RebuildSearchIndexTask>(name, options => { });
await scheduler.EnqueueAsync<SettlementTask, SettlementRequest>(name, request, options);
await scheduler.EnqueueAsync<SettlementTask, SettlementRequest>(name, request, options => { });

await scheduler.ScheduleAsync<RebuildSearchIndexTask>(name, options);
await scheduler.ScheduleAsync<RebuildSearchIndexTask>(name, options => { });
await scheduler.ScheduleAsync<SettlementTask, SettlementRequest>(name, request, options);
await scheduler.ScheduleAsync<SettlementTask, SettlementRequest>(name, request, options => { });
```

The generic constraints bind `TTask` to `IMuleTask` or `IMuleTask<TRequest>`, so a request cannot accidentally be scheduled against an incompatible task.

One-time work can run immediately or at a future instant:

```csharp
var receipt = await scheduler.EnqueueAsync<SettlementTask, SettlementRequest>(
    MuleTaskName.From($"billing.settlement.{Ulid.NewUlid()}"),
    new SettlementRequest("MXN", 250),
    options =>
    {
        options.ExecuteOnUtc = DateTimeOffset.UtcNow.AddMinutes(10);
        options.Lane = "settlements";
        options.CorrelationId = "close-2026-11";
        options.RequestVersion = 2;
        options.Metadata["tenant"] = "north";
    },
    cancellationToken);
```

Recurring schedules use cron, timezone, execution bounds, and overlap policies:

```csharp
var schedule = await scheduler.ScheduleAsync<SettlementTask, SettlementRequest>(
    MuleTaskName.From("billing.settlement.frequent"),
    new SettlementRequest("USD", 100),
    options =>
    {
        options.Cron = "*/30 * * * * *";
        options.CronFormat = MuleCronFormat.IncludeSeconds;
        options.TimeZone = "UTC";
        options.Lane = "settlements";
        options.Misfire = MuleMisfirePolicy.CatchUp;
        options.Overlap = MuleOverlapPolicy.Queue;
        options.MaxCatchUpOccurrences = 20;
        options.MaxMisfireLookback = TimeSpan.FromHours(6);
        options.MaxJitter = TimeSpan.FromSeconds(3);
        options.MaxOccurrences = 1_000;
    },
    cancellationToken);
```

`MuleTaskEnqueueOptions` controls `ExecuteOnUtc`, lane, correlation id, request version, and metadata. `MuleTaskScheduleOptions` controls cron format, timezone, lane, enabled state, start/end bounds, maximum occurrences, deterministic jitter, request version, and the following policies:

- `MuleMisfirePolicy.Skip`: advance past missed times without creating work.
- `MuleMisfirePolicy.RunOnce`: create one occurrence after recovery.
- `MuleMisfirePolicy.CatchUp`: recreate missed occurrences within the configured count and lookback limits.
- `MuleOverlapPolicy.Allow`: occurrences may execute concurrently.
- `MuleOverlapPolicy.Skip`: a due occurrence is recorded as skipped while earlier work is active.
- `MuleOverlapPolicy.Queue`: later occurrences wait until earlier work for the schedule is terminal.

### Schedule Operations

Use `IMuleScheduleManager` for operational changes:

```csharp
await schedules.PauseAsync(name, cancellationToken);
await schedules.ResumeAsync(name, cancellationToken);
await schedules.TriggerAsync(name, cancellationToken);
await schedules.DeleteAsync(name, cancellationToken);
```

Pause and resume preserve the schedule. Trigger creates an immediately due manual occurrence with the current request snapshot. Delete is idempotent and rejects schedules that still own active occurrences.

### Coordination And Recovery

The default `MuleSchedulingMode.Scheduled` mode sleeps until the nearest schedule, pending occurrence, cleanup deadline, or in-process signal. `MuleSchedulingMode.Polling` is available for hosts that prefer a fixed recovery interval.

```csharp
.UseScheduling(scheduling => scheduling.Configure(options =>
{
    options.Mode = MuleSchedulingMode.Scheduled;
    options.ScheduleBatchSize = 100;
    options.OccurrenceBatchSize = 500;
    options.LockTimeout = TimeSpan.FromMinutes(2);
    options.MaterializationRetryDelay = TimeSpan.FromSeconds(5);
    options.CompletedOccurrenceRetention = TimeSpan.FromDays(30);
    options.CleanupInterval = TimeSpan.FromHours(1);
    options.CleanupBatchSize = 500;
}))
```

Startup always checks durable schedules and pending occurrences, including work left behind by a stopped replica. Schedule and occurrence claims use leases and optimistic concurrency, so multiple replicas can coordinate over the same store. Materialization and cleanup operate in batches. Terminal occurrence states are monotonic, preventing a late enqueue link from regressing a task that already completed or failed.

Scheduling provides at-least-once execution through Mule. Tasks should be idempotent whenever the external side effect cannot be atomically committed with Mule storage.

Reference measurements from the included benchmarks are intentionally separated from correctness tests:

| Scenario | Result |
| --- | ---: |
| Typed one-time enqueue | 10.02 us, 1.82 KB allocated |
| Recurring schedule upsert | 13.04 us, 2.34 KB allocated |
| 1,000 tasks, two replicas, SQLite WAL, parallelism 32 | 72.1 tasks/s |
| Duplicate executions in the two-replica load run | 0 |

The load run completed all 1,000 tasks in 13.88 seconds on the validation machine. Treat these numbers as a reproducible baseline, not a capacity promise for a different database, network, task duration, or host. Run the benchmark and load harness in the target environment:

```bash
dotnet run -c Release --project benchmarks/Mule.Benchmarks/Mule.Benchmarks.csproj --framework net8.0 -- --filter "*Scheduling*"
dotnet run -c Release --project benchmarks/Mule.Scheduling.LoadTests/Mule.Scheduling.LoadTests.csproj --framework net8.0 -- --actions 1000 --parallelism 32 --batch-size 250
```

### EF Core Storage

`Mule.DurableActions.Scheduling.EntityFrameworkCore` composes scheduling entities into the same application `DbContext` used by Mule. The host does not add `DbSet` properties or call a scheduling model method:

```csharp
services.AddDbContext<AppDbContext>(options => options.UseSqlite(connectionString));

services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>()
    .UseScheduling(scheduling => scheduling
        .AddTasksFromAssemblyContaining<SettlementTask>()
        .UseEntityFrameworkCore<AppDbContext>(storage => storage
            .ConfigureSchedules(entity =>
                entity.Property(x => x.Name).HasMaxLength(160))
            .ConfigureOccurrences(entity =>
                entity.Property(x => x.CorrelationId).HasMaxLength(96)))));
```

The package uses only EF Core APIs and provider-neutral defaults. `ConfigureSchedules(...)` and `ConfigureOccurrences(...)` let the host extend column types, lengths, indexes, and provider-specific details without modifying Mule entities. Because scheduling uses the host context, schedule changes can participate in the host transaction.

### Control Plane

Add Scheduling to the existing agent and server registrations. The same integration works with local or gRPC transports:

```csharp
services.AddMuleControlPlane(controlPlane => controlPlane
    .UseEntityFrameworkCore(options => options.UseSqlite(controlPlaneConnection))
    .UseMuleScheduling()
    .UseWeb(options => options.RoutePrefix = "operations")
    .UseMuleSchedulingWeb());

services.AddMule(mule => mule
    .UseScheduling(scheduling => scheduling
        .AddTasksFromAssemblyContaining<SettlementTask>())
    .UseControlPlaneAgent(options =>
    {
        options.Identity = new ControlPlaneAgentIdentity
        {
            ServiceId = ServiceId.From("billing-api"),
            Environment = EnvironmentId.From("production"),
            InstanceId = InstanceId.From(Environment.MachineName)
        };
    }, agent => agent
        .UseMuleScheduling()
        .UseLocalTransport()));
```

The existing Control Plane gains a scheduling dashboard, schedule catalog, execution history, and authorized pause, resume, trigger, and delete commands. Events use the normal durable agent journal and the normal local or central transport. SignalR sends coalesced invalidations, so the UI updates quickly without polling the grids continuously.

### Scheduling Tests

`Mule.DurableActions.Scheduling.Testing` supplies an in-memory provider and a manual clock:

```csharp
services.AddMule(mule => mule.UseScheduling(scheduling => scheduling
    .UseTesting(new DateTimeOffset(2026, 11, 27, 0, 0, 0, TimeSpan.Zero))
    .AddTask<SettlementTask, SettlementRequest>()));

var harness = provider.GetRequiredService<IMuleSchedulingTestHarness>();
var result = await harness.AdvanceAsync(TimeSpan.FromMinutes(1));
var occurrence = await harness.WaitForOccurrenceAsync(
    receipt.OccurrenceId,
    MuleTaskOccurrenceStatus.Enqueued);
```

Use `RunDueAsync()` to drain work at the current instant, `AdvanceAsync(...)` to move time forward, and the find/wait helpers to assert durable state without sleeping in tests.

Run the complete EF Core sample:

```bash
dotnet run --project samples/Mule.Samples.Scheduling/Mule.Samples.Scheduling.csproj --framework net8.0
```

The local Control Plane sample also enables Scheduling and exposes its UI under `/operations/scheduling`.

## Control Plane

Mule Control Plane is an optional operational layer for observing and controlling durable actions across one process or many independent services. The runtime remains responsible for executing work; the Control Plane receives lifecycle events, maintains read projections, tracks runtime instances, and routes commands back to the owning service.

![Mule Control Plane architecture](assets/control-plane-overview.png)

The same server model supports two topologies:

- **Local**: a host runs Mule, the Control Plane server, and the UI in one process. `UseLocalTransport()` keeps communication in process while preserving the same contracts, projections, leases, and command model used by the central topology.
- **Central**: runtime agents maintain duplex gRPC streams to a separate Control Plane server. One server can aggregate many services, environments, and replicas.

Lifecycle delivery is at least once. Every event has a ULID and an agent sequence; server ingestion is idempotent and acknowledges accepted and rejected event ids. Commands use leases, dispatch tokens, and durable runtime receipts so another replica can recover an abandoned command without accepting a stale result from the previous owner.

### Local Topology

Register the Control Plane server and UI, then chain the agent onto the existing Mule registration:

```csharp
builder.Services.AddMuleControlPlane(controlPlane => controlPlane
    .Configure(options =>
    {
        options.CommandLeaseDuration = TimeSpan.FromSeconds(30);
        options.AgentOfflineAfter = TimeSpan.FromMinutes(2);
    })
    .UseEntityFrameworkCore(
        options => options.UseSqlite("Data Source=control-plane.db"))
    .UseWeb(options =>
    {
        options.RoutePrefix = "operations";
        options.ApplicationName = "Mule Operations";
        options.RequireAuthorization = false;
    }));

builder.Services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>()
    .AddActionsFromAssemblyContaining<SendReceiptAction>()
    .UseControlPlaneAgent(options =>
    {
        options.Identity = new ControlPlaneAgentIdentity
        {
            ServiceId = ServiceId.From("billing-api"),
            Environment = EnvironmentId.From("production"),
            InstanceId = InstanceId.From(Environment.MachineName),
            ApplicationVersion = "4.0.0",
            Capabilities = ["cancel", "replay", "local"]
        };
    }, agent => agent
        .UseEntityFrameworkCoreJournal<AppDbContext>()
        .UseLocalTransport()));

app.MapMuleControlPlaneWeb();
```

`UseEntityFrameworkCoreJournal<TDbContext>()` installs an EF Core `SaveChangesInterceptor`. Mule does not require the application to modify its `DbContext`. Lifecycle journal rows are added through the same context and committed in the same transaction as durable action state. If the application transaction rolls back, its Control Plane event rolls back too.

The default agent journal is a durable JSON-lines file. It is useful for non-EF providers and simple hosts, but the EF journal is recommended when the runtime already uses `Mule.DurableActions.EntityFrameworkCore` and atomic action/event persistence is required.

### Central Topology

The central host registers storage, gRPC, and the web UI:

```csharp
builder.Services.AddMuleControlPlane(controlPlane => controlPlane
    .UseEntityFrameworkCore(
        options => options.UseNpgsql(configuration.GetConnectionString("ControlPlane")))
    .UseGrpcServer()
    .UseWeb(options =>
    {
        options.RoutePrefix = "operations";
        options.ApplicationName = "Mule Central Operations";
        options.RequireAuthorization = true;
        options.ViewPolicy = "MuleControlPlane.View";
        options.ExecutePolicy = "MuleControlPlane.Execute";
    }));

app.MapMuleControlPlaneGrpc();
app.MapMuleControlPlaneWeb();
```

Each runtime chains the gRPC transport onto its Mule registration:

```csharp
builder.Services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>()
    .AddActionsFromAssemblyContaining<SendReceiptAction>()
    .UseControlPlaneAgent(options =>
    {
        options.Identity = new ControlPlaneAgentIdentity
        {
            ServiceId = ServiceId.From("billing-api"),
            Environment = EnvironmentId.From("production"),
            InstanceId = InstanceId.From(Environment.MachineName),
            ApplicationVersion = "4.0.0",
            Capabilities = ["cancel", "replay", "grpc"]
        };
        options.BatchSize = 256;
        options.DispatchInterval = TimeSpan.FromSeconds(1);
        options.HeartbeatInterval = TimeSpan.FromSeconds(10);
    }, agent => agent
        .UseEntityFrameworkCoreJournal<AppDbContext>()
        .UseGrpcTransport(options =>
            options.Address = new Uri("https://control-plane.internal"))));
```

The agent reconnects after transport failures and replays journal entries that were not acknowledged. On startup, pending journal entries survive process restarts. Heartbeats expose the last acknowledged sequence, pending journal depth, and oldest pending event.

### Kubernetes Replicas

`ControlPlaneAgentIdentity` separates the stable identity of an application from the ephemeral identity of a running replica:

- `ServiceId` identifies the application and must remain the same across all its replicas.
- `EnvironmentId` identifies the deployment environment or operational boundary.
- `InstanceId` identifies one running agent. It must be unique among concurrently running replicas and is expected to change when Kubernetes replaces a pod.
- Durable work is identified by its `ActionId`, not by the replica that happens to execute it. An action can therefore be recovered by another replica without changing its durable identity.

Do not assign a fixed deployment name such as `billing-api` to `InstanceId`. Multiple pods sharing an instance identity would make heartbeats, journal acknowledgements, and instance-targeted commands indistinguishable. `Environment.MachineName` normally resolves to the pod hostname and is sufficient for a basic Kubernetes deployment, but the Downward API makes the identity source explicit and avoids collisions across pod incarnations.

Expose the pod name and UID to the container:

```yaml
env:
  - name: POD_NAME
    valueFrom:
      fieldRef:
        fieldPath: metadata.name
  - name: POD_UID
    valueFrom:
      fieldRef:
        fieldPath: metadata.uid
```

Compose a readable, incarnation-specific agent identity at startup:

```csharp
var podName = Environment.GetEnvironmentVariable("POD_NAME");
var podUid = Environment.GetEnvironmentVariable("POD_UID");
var instance = !string.IsNullOrWhiteSpace(podName) && !string.IsNullOrWhiteSpace(podUid)
    ? $"{podName}:{podUid}"
    : Environment.MachineName;

builder.Services.AddMule(mule => mule
    .UseControlPlaneAgent(options =>
    {
        options.Identity = new ControlPlaneAgentIdentity
        {
            ServiceId = ServiceId.From("billing-api"),
            Environment = EnvironmentId.From("production"),
            InstanceId = InstanceId.From(instance),
            ApplicationVersion = "4.0.0"
        };
    }, agent => agent.UseGrpcTransport(options =>
        options.Address = new Uri("https://control-plane.internal"))));
```

Commands created for a service and environment are not tied to the pod that originally executed an action; any active replica can claim them. A command explicitly targeted to an `InstanceId` is intentionally instance-scoped and is not rerouted if that pod disappears. The Control Plane considers an agent disconnected after `AgentOfflineAfter` (two minutes by default), while its previously recorded actions and events remain available as operational history.

### Optional Platform Modules

Control Plane capabilities are composed explicitly. Installing a runtime package does not load its server projection or UI, and installing a server module does not add its Razor pages until the corresponding `Web` registration is called.

```csharp
builder.Services.AddMuleControlPlane(controlPlane => controlPlane
    .UseEntityFrameworkCore(
        options => options.UseSqlite("Data Source=control-plane.db"))
    .UseWeb(options => options.RoutePrefix = "operations")
    .UseMuleGovernance()
    .UseMuleGovernanceWeb()
    .UseMuleRecoveryWorkbench(options =>
    {
        options.MaximumPreviewSize = 500;
        options.MaximumBatchSize = 500;
        options.MaximumTrackedBatches = 100;
    })
    .UseMuleRecoveryWorkbenchWeb()
    .UseMuleResults()
    .UseMuleResultsWeb()
    .UseMuleExecutionPlans()
    .UseMuleExecutionPlansWeb());

builder.Services.AddMule(mule => mule
    .UseEntityFrameworkCore<AppDbContext>()
    .UseGovernance(governance => governance.ConfigureDefault(policy =>
        policy.AdaptiveConcurrency = true))
    .UseResults()
    .UseEntityFrameworkResults<AppDbContext>()
    .UseExecutionPlans()
    .UseEntityFrameworkExecutionPlans<AppDbContext>()
    .UseControlPlaneAgent(agentOptions =>
    {
        agentOptions.Identity = runtimeIdentity;
    }, agent => agent
        .UseEntityFrameworkCoreJournal<AppDbContext>()
        .UseMuleGovernance()
        .UseMuleResults()
        .UseMuleExecutionPlans()
        .UseLocalTransport()));
```

The same module chain works with local and gRPC transports. The optional routes are:

| Module | Route | Purpose |
| --- | --- | --- |
| Governance | `/operations/governance` | Adaptive limits, throttling, circuits, pauses, and policy commands. |
| Recovery | `/operations/recovery` | Failure grouping, replay preview, selection, and tracked bulk recovery. |
| Results | `/operations/results` | Final results and ordered progress for durable actions. |
| Execution Plans | `/operations/plans` | Plan status, dependency steps, action ids, tenant, resource, and errors. |

All module grids use the same Zoorce shell, AG Grid conventions, 1/3/6-hour and 1/7/30/90/120-day ranges, copy controls for identifiers and errors, and event-driven SignalR invalidation. The default range is three hours. Adding a module without its `Web` package keeps the server API and projections available with no UI assets or navigation entry.

The Recovery Workbench can also be called directly:

```csharp
var preview = await recovery.PreviewAsync(new MuleRecoveryQuery(
    SinceUtc: DateTimeOffset.UtcNow.AddHours(-3),
    Lane: "payments",
    Take: 200), cancellationToken);

var batch = await recovery.ExecuteAsync(new MuleRecoveryBatchRequest(
    preview.Candidates.Where(candidate => candidate.Eligible)
        .Select(candidate => candidate.ActionId)
        .ToArray(),
    RequestedBy: currentUser,
    Reason: "Provider outage resolved"), cancellationToken);
```

Preview is side-effect free. Execute schedules durable replay commands and tracks accepted, completed, failed, and rejected items under a batch ULID. Existing replay idempotency, lineage, authorization, and replica leases remain authoritative.

### Agent Options

| Option | Default | Purpose |
| --- | ---: | --- |
| `Identity` | required | Stable service, environment, and replica identity sent with every event and heartbeat. |
| `JournalPath` | `.mule/control-plane/events.jsonl` | File journal path and command receipt sidecar location. |
| `BatchSize` | `128` | Maximum journal events sent in one transport batch. |
| `DispatchInterval` | `2 seconds` | Maximum idle wait before checking the journal again. |
| `HeartbeatInterval` | `30 seconds` | Runtime liveness and journal-state publication interval. |
| `ReconnectDelay` | `5 seconds` | Delay after event or command stream failures. |

### Server Options

| Option | Default | Purpose |
| --- | ---: | --- |
| `CommandBatchSize` | `32` | Maximum commands leased to an agent in one claim. |
| `CommandLeaseDuration` | `1 minute` | Time before another replica may recover an unfinished command. |
| `CommandPollInterval` | `5 seconds` | Fallback wait when no command is available. New commands also pulse waiting local readers. |
| `AgentOfflineAfter` | `2 minutes` | Heartbeat age after which a runtime is no longer counted as connected. |

### Storage Model Customization

The Control Plane server storage is pure EF Core and does not contain provider-specific SQL. The package supplies portable defaults, while the host can extend or replace field mappings and indexes:

```csharp
controlPlane.UseEntityFrameworkCore(
    options => options.UseNpgsql(connectionString),
    model =>
    {
        model.ConfigureEvents = entity =>
            entity.Property(x => x.Payload).HasColumnType("bytea");

        model.ConfigureActions = entity =>
            entity.Property(x => x.CorrelationId).HasMaxLength(80);

        model.ConfigureAgents = entity =>
            entity.Property(x => x.ApplicationVersion).HasMaxLength(64);

        model.ConfigureCommands = entity =>
            entity.Property(x => x.Reason).HasMaxLength(500);

        model.ConfigureActivity = entity =>
            entity.HasIndex(x => x.BucketOnUtc);
    });
```

Available hooks are `ConfigureEvents`, `ConfigureActions`, `ConfigureAgents`, `ConfigureCommands`, and `ConfigureActivity`. They run after Mule's defaults, following open/closed storage design: the contracts stay stable while each host controls provider details.

### Authentication And Transport

The web package uses normal ASP.NET Core authorization policies. Keep `RequireAuthorization = true` outside local development and register `ViewPolicy` and `ExecutePolicy` in the host.

Runtime command authorization is independent from UI authorization. Replace the permissive default with an application policy:

```csharp
agent.UseCommandAuthorization<RuntimeCommandAuthorization>();

public sealed class RuntimeCommandAuthorization : IControlPlaneAuthorizationPolicy
{
    public ValueTask<bool> CanExecuteAsync(
        ControlPlaneCommandEnvelope command,
        CancellationToken cancellationToken = default)
        => ValueTask.FromResult(command.RequestedBy is not null);
}
```

For managed identity, mTLS, signed headers, or another authentication mechanism, provide an `IControlPlaneCredentialProvider`. `GrpcControlPlaneOptions.ChannelOptions` and `ChannelFactory` also allow the host to own handler, certificate, proxy, and channel construction:

```csharp
builder.Services.AddSingleton<IControlPlaneCredentialProvider, RuntimeCredentialProvider>();

agent.UseGrpcTransport(options =>
{
    options.Address = new Uri("https://control-plane.internal");
    options.ChannelFactory = (address, channelOptions) =>
    {
        channelOptions.HttpHandler = BuildAuthenticatedHandler();
        return GrpcChannel.ForAddress(address, channelOptions);
    };
});
```

Mule does not require or expose a connection string for this transport. Credential acquisition and channel ownership stay in the host.

### Commands And Extension Points

Cancel and replay handlers are registered by the agent package. Commands are durable on the server, targeted by service and environment, optionally targeted to one instance, and completed only when the active dispatch token matches.

Additional runtime commands can be registered without adding every action to DI:

```csharp
agent.AddCommandHandler<RefreshCacheCommandHandler>();

public sealed class RefreshCacheCommandHandler : IControlPlaneCommandHandler
{
    public ControlPlaneCommandKind Kind => (ControlPlaneCommandKind)100;

    public async ValueTask<ControlPlaneCommandExecutionResult> ExecuteAsync(
        ControlPlaneCommandEnvelope command,
        CancellationToken cancellationToken = default)
    {
        await RefreshAsync(cancellationToken);
        return ControlPlaneCommandExecutionResult.Completed("Cache refreshed.");
    }
}
```

The public extension contracts are:

- `IControlPlaneJournal`: append, read, acknowledge, and inspect durable agent events.
- `IControlPlaneTransport`: event batches, heartbeats, command stream, and command results.
- `IControlPlaneIngestion`: transport-neutral server ingestion.
- `IControlPlaneQueryService`: dashboard, action, event, agent, and command read models.
- `IControlPlaneCommandService`: idempotent command scheduling and result lookup.
- `IControlPlaneCommandHandler`: runtime command execution.
- `IControlPlaneAuthorizationPolicy`: runtime authorization before command execution.
- `IControlPlaneCredentialProvider`: per-connection gRPC metadata.

### Operations UI

`Mule.DurableActions.ControlPlane.Web` uses the Zoorce application shell, AG Grid for action, runtime, and command catalogs, and Apache ECharts for operational charts. SignalR publishes coalesced invalidations after state changes, so dashboards refresh quickly without requiring exact event-by-event realtime delivery.

The dashboard includes pending, executing, completed, failed, and cancelled totals; connected runtime instances; backlog by lane; failures by action key; and 24-hour activity. The action catalog exposes Trace ID, Action ID, Correlation ID, lifecycle history, and authorized cancel/replay commands. Search accepts any of those identifiers.

Selecting an action opens its operational details and attempt timeline. Each attempt shows its ordinal, start, failure, scheduled retry, error summary, next-attempt timestamp, runtime instance, and trace identifier when available. The grid's `Attempts` column remains the compact total; the timeline is the detailed execution history. Actions recorded before trace propagation was enabled remain visible with no Trace ID because Mule does not invent identifiers retroactively.

### Control Plane Samples

Run a self-contained runtime and local Control Plane:

```bash
dotnet run --project samples/Mule.ControlPlane.LocalSample/Mule.ControlPlane.LocalSample.csproj --framework net10.0
```

Open the `/operations` URL printed by ASP.NET Core. Enqueue a sample batch with `POST /sample/enqueue?count=25`, or start a two-step durable payment plan with `POST /sample/plans/start` and inspect it under `/operations/plans`.

Run the central topology in two terminals:

```bash
dotnet run --project samples/Mule.ControlPlane.ServerSample/Mule.ControlPlane.ServerSample.csproj --framework net10.0
dotnet run --project samples/Mule.ControlPlane.RuntimeSample/Mule.ControlPlane.RuntimeSample.csproj --framework net10.0
```

The central UI is available at `http://localhost:5089/operations`; the runtime connects to the HTTP/2 gRPC endpoint on port `5088` and continuously emits sample work.

## Diagnostics

Providers expose `IMuleDiagnostics`:

```csharp
var diagnostics = scope.ServiceProvider.GetRequiredService<IMuleDiagnostics>();
var snapshot = await diagnostics.GetSnapshotAsync();
```

The snapshot includes:

- pending count
- ready pending count
- deferred pending count
- locked count
- completed count
- failed count
- expired lock count
- duplicates ignored by idempotency
- throughput per minute
- completed per minute by lane
- completed per minute by action key
- runtime completed count
- runtime failed count
- replay schedules accepted
- replay actions materialized
- idempotent replay requests observed
- replay requests rejected
- replay materialization retries
- replay materialization failures
- runtime failed count by lane
- runtime failed count by action key
- claimed count by lane
- waiting execution count by lane
- executing count by lane
- executor saturation count by lane
- oldest waiting execution age by lane
- oldest pending timestamp
- oldest locked timestamp
- oldest failed timestamp
- oldest pending age
- oldest locked age
- average enqueue-to-execution latency
- average execution latency
- average enqueue-to-terminal latency
- backlog by lane
- backlog by action key
- failures by action key
- retries by action key
- deferrals by lane and reason
- execution-key contention by lane
- immediate activations omitted and recovered

## Testing

Use the testing package to register Mule with in-memory storage and a test harness:

```csharp
services.AddMule(mule => mule
    .UseTesting()
    .AddActionsFromAssemblyContaining<SendReceiptAction>());
```

Then wait for actions deterministically in tests:

```csharp
var actionId = await mule.EnqueueAsync(
    BillingActionKeys.CapturePayment,
    new CapturePayment(orderId, amount),
    cancellationToken);

var harness = provider.GetRequiredService<IMuleTestHarness>();
var action = await harness.WaitForActionAsync(
    actionId,
    DurableActionStatus.Completed);
```

The harness also exposes replay helpers:

```csharp
var request = new MuleReplayRequest { RequestId = Ulid.NewUlid() };
var scheduled = await harness.ReplayAsync(failedActionId, request);

await harness.WaitForReplayAsync(
    request.RequestId,
    MuleReplayStatus.Materialized);

var completedReplay = await harness.WaitForActionAsync(
    scheduled.ReplayActionId,
    DurableActionStatus.Completed);
```

The EF Core test suite includes optional SQL Server integration tests. Set `MULE_SQLSERVER_CONNECTION_STRING` to run them locally; without that variable, they are skipped. The tests create and drop temporary databases and validate concurrent deduplication plus atomic claiming across replica-like workers.

## Manual Registration

Assembly discovery is the default recommendation. Manual registration remains available for advanced cases:

```csharp
mule.For<CapturePaymentAction, CapturePayment>(
    BillingActionKeys.CapturePayment);
```

If you already have an application service registered in DI and want Mule to call it directly:

```csharp
mule.For<PaymentGateway, CapturePayment>(
    BillingActionKeys.CapturePayment,
    static (gateway, context, cancellationToken) =>
        gateway.CaptureAsync(context.Payload, cancellationToken));
```

Use these overloads sparingly in large applications. Discovery keeps startup composition clean as action count grows.

## Samples

Run the basic sample:

```bash
dotnet run --project samples/Mule.Samples.Basic/Mule.Samples.Basic.csproj --framework net8.0
```

Expected output:

```text
Sending receipt for order-1001 to mario@example.com.
Action samples.send-receipt.v1 finished with status Completed.
```

Run the testing sample:

```bash
dotnet run --project samples/Mule.Samples.Testing/Mule.Samples.Testing.csproj --framework net8.0
```

Expected output:

```text
Observed action samples.testing.send-receipt.v1 with status Completed.
Captured receipt for order-1001 to mario@example.com.
```

Run the manual replay sample:

```bash
dotnet run --project samples/Mule.Samples.Replay/Mule.Samples.Replay.csproj --framework net8.0
```

The sample intentionally fails an action, schedules a replay after the dependency recovers, and waits for the new action to complete while the original remains failed.

Run the Redis-only sample against a local Redis instance:

```bash
docker run --rm -p 6379:6379 redis:7-alpine redis-server --appendonly yes
dotnet run --project samples/Mule.Samples.Redis/Mule.Samples.Redis.csproj --framework net8.0
```

Set `MULE_REDIS_CONNECTION_STRING` when Redis is not available at `localhost:6379`. The sample enqueues a payment action, waits for its handler, and reads the completed count from `IMuleDiagnostics` backed entirely by Redis.

The three Control Plane samples are documented in the [Control Plane](#control-plane) section and demonstrate local and central deployments with the same server model.
