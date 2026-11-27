namespace Mule.ControlPlane.Tests;

using System.Reflection;
using System.Text.Json;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Metadata.Conventions;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Server;
using Mule.ControlPlane.Storage.EntityFrameworkCore;

public sealed class ControlPlaneStoreConcurrencyTests
{
    [Fact]
    public async Task IngestAndHeartbeatRetryAfterAnUpdateFailure()
    {
        await using var connection = new SqliteConnection("Data Source=:memory:");
        await connection.OpenAsync();
        var identity = Identity();

        await using (var db = await CreateDatabaseAsync(connection, new ThrowOnceSaveInterceptor(new DbUpdateException("transient"))))
        {
            var store = Store(db);
            var ack = await store.IngestAsync(identity, [Event(identity, 1)]);
            Assert.Single(ack.AcceptedEventIds);
            Assert.Single(await db.Events.AsNoTracking().ToListAsync());
        }

        await using (var db = await CreateDatabaseAsync(connection, new ThrowOnceSaveInterceptor(new DbUpdateException("transient"))))
        {
            var store = Store(db);
            await store.RecordHeartbeatAsync(new ControlPlaneHeartbeat
            {
                Agent = identity,
                SentOnUtc = DateTimeOffset.UtcNow,
                LastAcknowledgedSequence = 7
            });
            Assert.Equal(7, (await db.Agents.AsNoTracking().SingleAsync()).LastAcknowledgedSequence);
        }
    }

    [Fact]
    public async Task AddCommandReturnsTheWinnerOfAnIdempotencyRace()
    {
        await using var connection = new SqliteConnection("Data Source=:memory:");
        await connection.OpenAsync();
        var cleanOptions = Options(connection);
        await using (var setup = new ControlPlaneDbContext(cleanOptions))
            await setup.Database.EnsureCreatedAsync();

        var command = Command(Identity());
        var interceptor = new PersistCommandThenFailInterceptor(cleanOptions);
        var contestedOptions = Options(connection, interceptor);
        await using var db = new ControlPlaneDbContext(contestedOptions);

        var persisted = await Store(db).AddCommandAsync(command);

        Assert.Equal(command.CommandId, persisted.CommandId);
        await using var verification = new ControlPlaneDbContext(cleanOptions);
        Assert.Equal(1, await verification.Commands.CountAsync());
    }

    [Fact]
    public async Task AddCommandRethrowsWhenAnUpdateFailureHasNoPersistedWinner()
    {
        await using var connection = new SqliteConnection("Data Source=:memory:");
        await connection.OpenAsync();
        await using var db = await CreateDatabaseAsync(connection, new ThrowOnceSaveInterceptor(new DbUpdateException("failed")));

        await Assert.ThrowsAsync<DbUpdateException>(() => Store(db).AddCommandAsync(Command(Identity())).AsTask());
    }

    [Fact]
    public async Task CommandConcurrencyLossIsIgnoredForClaimResultAndExpiration()
    {
        await using var connection = new SqliteConnection("Data Source=:memory:");
        await connection.OpenAsync();
        var cleanOptions = Options(connection);
        var identity = Identity();
        var now = DateTimeOffset.UtcNow;
        var pending = Record(Command(identity));
        var dispatched = Record(Command(identity));
        dispatched.Status = ControlPlaneCommandStatus.Dispatched;
        dispatched.DispatchToken = Ulid.NewUlid();
        dispatched.DispatchedInstanceId = identity.InstanceId.Value;
        dispatched.LeaseExpiresOnUtc = now.AddMinutes(1);
        await using (var setup = new ControlPlaneDbContext(cleanOptions))
        {
            await setup.Database.EnsureCreatedAsync();
            setup.Commands.AddRange(pending, dispatched);
            await setup.SaveChangesAsync();
        }

        await using (var db = new ControlPlaneDbContext(Options(connection,
            new ThrowOnceSaveInterceptor(new DbUpdateConcurrencyException("lost claim")))))
        {
            Assert.Empty(await Store(db).ClaimCommandsAsync(identity, 1, now));
        }

        await using (var db = new ControlPlaneDbContext(Options(connection,
            new ThrowOnceSaveInterceptor(new DbUpdateConcurrencyException("lost result")))))
        {
            await Store(db).RecordCommandResultAsync(new ControlPlaneCommandResult
            {
                CommandId = dispatched.CommandId,
                Agent = identity,
                Status = ControlPlaneCommandStatus.Completed,
                OccurredOnUtc = now,
                DispatchToken = dispatched.DispatchToken
            });
        }

        var expired = Record(Command(identity));
        expired.ExpiresOnUtc = now.AddMinutes(-1);
        await using (var setup = new ControlPlaneDbContext(cleanOptions))
        {
            setup.Commands.RemoveRange(await setup.Commands.ToListAsync());
            await setup.SaveChangesAsync();
            setup.Commands.Add(expired);
            await setup.SaveChangesAsync();
        }

        await using (var db = new ControlPlaneDbContext(Options(connection,
            new ThrowOnceSaveInterceptor(new DbUpdateConcurrencyException("lost expiration")))))
        {
            Assert.Empty(await Store(db).ClaimCommandsAsync(identity, 10, now));
        }
    }

    [Fact]
    public async Task StorePrivateGuardsCoverEveryEligibilityAndParsingOutcome()
    {
        var identity = Identity();
        var now = DateTimeOffset.UtcNow;
        var pending = Record(Command(identity));
        Assert.True(InvokeStatic<bool>("CanClaim", pending, identity.InstanceId.Value, now));
        var terminal = Record(Command(identity));
        terminal.Status = ControlPlaneCommandStatus.Completed;
        Assert.False(InvokeStatic<bool>("CanClaim", terminal, identity.InstanceId.Value, now));
        var leased = Record(Command(identity));
        leased.Status = ControlPlaneCommandStatus.Dispatched;
        leased.LeaseExpiresOnUtc = now.AddMinutes(1);
        Assert.False(InvokeStatic<bool>("CanClaim", leased, identity.InstanceId.Value, now));
        var recoverable = Record(Command(identity));
        recoverable.Status = ControlPlaneCommandStatus.Dispatched;
        recoverable.LeaseExpiresOnUtc = now.AddMinutes(-1);
        Assert.True(InvokeStatic<bool>("CanClaim", recoverable, identity.InstanceId.Value, now));
        var expired = Record(Command(identity));
        expired.ExpiresOnUtc = now;
        Assert.False(InvokeStatic<bool>("CanClaim", expired, identity.InstanceId.Value, now));
        var targetedElsewhere = Record(Command(identity));
        targetedElsewhere.TargetInstanceId = "another";
        Assert.False(InvokeStatic<bool>("CanClaim", targetedElsewhere, identity.InstanceId.Value, now));
        var targetedHere = Record(Command(identity));
        targetedHere.TargetInstanceId = identity.InstanceId.Value;
        Assert.True(InvokeStatic<bool>("CanClaim", targetedHere, identity.InstanceId.Value, now));
        var leaseMissing = Record(Command(identity));
        leaseMissing.Status = ControlPlaneCommandStatus.Dispatched;
        leaseMissing.LeaseExpiresOnUtc = null;
        Assert.False(InvokeStatic<bool>("CanClaim", leaseMissing, identity.InstanceId.Value, now));

        foreach (var status in Enum.GetValues<ControlPlaneCommandStatus>())
            foreach (var lease in new DateTimeOffset?[] { null, now.AddMinutes(-1), now.AddMinutes(1) })
                foreach (var expiration in new DateTimeOffset?[] { null, now.AddMinutes(-1), now.AddMinutes(1) })
                    foreach (var target in new[] { null, identity.InstanceId.Value, "another" })
                    {
                        var candidate = Record(Command(identity));
                        candidate.Status = status;
                        candidate.LeaseExpiresOnUtc = lease;
                        candidate.ExpiresOnUtc = expiration;
                        candidate.TargetInstanceId = target;
                        _ = InvokeStatic<bool>("CanClaim", candidate, identity.InstanceId.Value, now);
                    }

        Assert.Equal(TimeSpan.FromSeconds(3), InvokeStatic<TimeSpan>("Normalize", TimeSpan.Zero, TimeSpan.FromSeconds(3)));
        Assert.Equal(TimeSpan.FromSeconds(2), InvokeStatic<TimeSpan>("Normalize", TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(3)));
        Assert.Equal(0L, InvokeStatic<long>("GetContiguousSequence", (object)Array.Empty<ControlPlaneEventEnvelope>()));
        Assert.Equal(1L, InvokeStatic<long>("GetContiguousSequence", (object)new[] { Event(identity, 1), Event(identity, 3) }));
        Assert.Equal(3L, InvokeStatic<long>("GetContiguousSequence", (object)new[] { Event(identity, 1), Event(identity, 2), Event(identity, 3) }));

        Assert.Null(InvokeStatic<string>("ReadError", (object)null));
        Assert.Null(InvokeStatic<string>("ReadError", Array.Empty<byte>()));
        Assert.Null(InvokeStatic<string>("ReadError", "{}"u8.ToArray()));
        Assert.Null(InvokeStatic<string>("ReadError", "{"u8.ToArray()));
        Assert.Equal("failure", InvokeStatic<string>("ReadError", JsonSerializer.SerializeToUtf8Bytes(new { error = "failure" })));

        Assert.Null(InvokeStatic<DateTimeOffset?>("ReadDateTimeOffset", (object)null, "next"));
        Assert.Null(InvokeStatic<DateTimeOffset?>("ReadDateTimeOffset", Array.Empty<byte>(), "next"));
        Assert.Null(InvokeStatic<DateTimeOffset?>("ReadDateTimeOffset", "{}"u8.ToArray(), "next"));
        Assert.Null(InvokeStatic<DateTimeOffset?>("ReadDateTimeOffset", JsonSerializer.SerializeToUtf8Bytes(new { next = "invalid" }), "next"));
        Assert.Null(InvokeStatic<DateTimeOffset?>("ReadDateTimeOffset", "{"u8.ToArray(), "next"));
        var timestamp = now.AddMinutes(2);
        Assert.Equal(timestamp, InvokeStatic<DateTimeOffset?>("ReadDateTimeOffset", JsonSerializer.SerializeToUtf8Bytes(new { next = timestamp }), "next"));

        Assert.Null(InvokeStatic<string>("ReadTraceId", (object)null));
        Assert.Null(InvokeStatic<string>("ReadTraceId", "null"));
        Assert.Null(InvokeStatic<string>("ReadTraceId", "{"));
        Assert.Null(InvokeStatic<string>("ReadTraceId", "{}"));
        Assert.Null(InvokeStatic<string>("ReadTraceId", JsonSerializer.Serialize(new Dictionary<string, string>
        {
            ["traceparent"] = "invalid"
        })));
        Assert.NotNull(InvokeStatic<string>("ReadTraceId", JsonSerializer.Serialize(new Dictionary<string, string>
        {
            ["TraceParent"] = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
        })));

        Assert.Null(InvokeStatic<int?>("ReadInt32", (object)null, "attempt"));
        Assert.Null(InvokeStatic<int?>("ReadInt32", Array.Empty<byte>(), "attempt"));
        Assert.Null(InvokeStatic<int?>("ReadInt32", "{}"u8.ToArray(), "attempt"));
        Assert.Null(InvokeStatic<int?>("ReadInt32", JsonSerializer.SerializeToUtf8Bytes(new { attempt = long.MaxValue }), "attempt"));
        Assert.Null(InvokeStatic<int?>("ReadInt32", "{"u8.ToArray(), "attempt"));
        Assert.Equal(3, InvokeStatic<int?>("ReadInt32", JsonSerializer.SerializeToUtf8Bytes(new { attempt = 3 }), "attempt"));

        Assert.Null(InvokeStatic<string>("ReadString", (object)null, "value"));
        Assert.Null(InvokeStatic<string>("ReadString", Array.Empty<byte>(), "value"));
        Assert.Null(InvokeStatic<string>("ReadString", "{}"u8.ToArray(), "value"));
        Assert.Null(InvokeStatic<string>("ReadString", JsonSerializer.SerializeToUtf8Bytes(new { value = 3 }), "value"));
        Assert.Null(InvokeStatic<string>("ReadString", "{"u8.ToArray(), "value"));
        Assert.Equal("found", InvokeStatic<string>("ReadString", JsonSerializer.SerializeToUtf8Bytes(new { value = "found" }), "value"));
    }

    [Fact]
    public async Task ExpirationGuardIgnoresMissingTerminalUnboundedAndFutureCommands()
    {
        await using var db = new ControlPlaneDbContext(new DbContextOptionsBuilder<ControlPlaneDbContext>()
            .UseInMemoryDatabase(Guid.NewGuid().ToString()).Options);
        await db.Database.EnsureCreatedAsync();
        var identity = Identity();
        var now = DateTimeOffset.UtcNow;
        var terminal = Record(Command(identity));
        terminal.Status = ControlPlaneCommandStatus.Completed;
        terminal.ExpiresOnUtc = now.AddMinutes(-1);
        var unbounded = Record(Command(identity));
        var future = Record(Command(identity));
        future.ExpiresOnUtc = now.AddMinutes(1);
        db.Commands.AddRange(terminal, unbounded, future);
        await db.SaveChangesAsync();
        var store = Store(db);

        await InvokeInstanceAsync(store, "TryExpireCommandAsync", Ulid.NewUlid(), now, CancellationToken.None);
        await InvokeInstanceAsync(store, "TryExpireCommandAsync", terminal.CommandId, now, CancellationToken.None);
        await InvokeInstanceAsync(store, "TryExpireCommandAsync", unbounded.CommandId, now, CancellationToken.None);
        await InvokeInstanceAsync(store, "TryExpireCommandAsync", future.CommandId, now, CancellationToken.None);

        Assert.All(await db.Commands.AsNoTracking().ToListAsync(), item => Assert.NotEqual(ControlPlaneCommandStatus.Expired, item.Status));
    }

    [Fact]
    public async Task RawOptionalStorageValuesMapToPortableContracts()
    {
        await using var db = new ControlPlaneDbContext(new DbContextOptionsBuilder<ControlPlaneDbContext>()
            .UseInMemoryDatabase(Guid.NewGuid().ToString()).Options);
        await db.Database.EnsureCreatedAsync();
        var identity = Identity();
        var actionId = Ulid.NewUlid();
        var now = DateTimeOffset.UtcNow;
        db.Actions.Add(new ControlPlaneActionProjection
        {
            ServiceId = identity.ServiceId.Value,
            Environment = identity.Environment.Value,
            ActionId = actionId,
            InstanceId = identity.InstanceId.Value,
            ActionKey = "raw.action",
            Lane = null,
            Status = DurableActionStatus.Pending,
            CreatedOnUtc = now,
            UpdatedOnUtc = now
        });
        var rawEvent = new ControlPlaneStoredEvent
        {
            EventId = Ulid.NewUlid(),
            ServiceId = identity.ServiceId.Value,
            Environment = identity.Environment.Value,
            InstanceId = identity.InstanceId.Value,
            Sequence = 1,
            Kind = ControlPlaneEventKind.ActionCreated,
            PayloadType = "mule.raw.v1",
            Payload = null,
            OccurredOnUtc = now,
            ActionId = actionId,
            ActionKey = null,
            Metadata = null
        };
        var command = Record(Command(identity));
        command.Status = ControlPlaneCommandStatus.Completed;
        command.ResultOnUtc = now;
        command.ResultPayload = null;
        command.TargetInstanceId = null;
        command.DispatchedInstanceId = null;
        db.Commands.Add(command);
        await db.SaveChangesAsync();
        var store = Store(db);

        var dashboard = await store.GetDashboardAsync();
        var storedEvent = InvokeStaticByFirstParameter<ControlPlaneEventEnvelope>("ToEnvelope", rawEvent);
        var result = await store.GetCommandResultAsync(command.CommandId);

        Assert.Equal(1, dashboard.BacklogByLane[MuleSettings.DefaultLane]);
        Assert.Empty(storedEvent.Payload);
        Assert.Equal(default, storedEvent.ActionKey);
        Assert.Empty(storedEvent.Metadata);
        Assert.Equal(InstanceId.From("unknown"), result.Agent.InstanceId);
        Assert.Empty(result.Payload);
    }

    [Fact]
    public async Task ResultFillsMissingDispatchIdentityAndUnknownEventsRemainQueryable()
    {
        await using var db = new ControlPlaneDbContext(new DbContextOptionsBuilder<ControlPlaneDbContext>()
            .UseInMemoryDatabase(Guid.NewGuid().ToString()).Options);
        await db.Database.EnsureCreatedAsync();
        var identity = Identity();
        var now = DateTimeOffset.UtcNow;
        var command = Record(Command(identity));
        command.Status = ControlPlaneCommandStatus.Dispatched;
        command.DispatchToken = Ulid.NewUlid();
        command.DispatchedInstanceId = null;
        command.LeaseExpiresOnUtc = now.AddMinutes(1);
        db.Commands.Add(command);
        await db.SaveChangesAsync();
        var store = Store(db);

        await store.RecordCommandResultAsync(new ControlPlaneCommandResult
        {
            CommandId = command.CommandId,
            Agent = identity,
            Status = ControlPlaneCommandStatus.Completed,
            OccurredOnUtc = now,
            DispatchToken = command.DispatchToken
        });
        var persisted = await db.Commands.AsNoTracking().SingleAsync();
        Assert.Equal(identity.InstanceId.Value, persisted.DispatchedInstanceId);

        var unknown = Event(identity, 1) with { Kind = (ControlPlaneEventKind)999 };
        await store.IngestAsync(identity, [unknown]);
        Assert.Equal(DurableActionStatus.Pending, (await store.GetActionAsync(unknown.ActionId)).Status);

        var rawCommand = Record(Command(identity));
        rawCommand.TargetInstanceId = " ";
        rawCommand.Payload = null;
        var envelope = InvokeStaticByFirstParameter<ControlPlaneCommandEnvelope>("ToEnvelope", rawCommand);
        Assert.Null(envelope.TargetInstanceId);
        Assert.Empty(envelope.Payload);
    }

    [Fact]
    public void HostCanCustomizeEveryControlPlaneEntity()
    {
        var invoked = new HashSet<string>();
        var modelBuilder = new ModelBuilder(new ConventionSet());
        modelBuilder.UseMuleControlPlaneModel(options =>
        {
            options.ConfigureEvents = _ => invoked.Add("events");
            options.ConfigureActions = _ => invoked.Add("actions");
            options.ConfigureAgents = _ => invoked.Add("agents");
            options.ConfigureCommands = _ => invoked.Add("commands");
            options.ConfigureActivity = _ => invoked.Add("activity");
        });

        Assert.Equal(["actions", "activity", "agents", "commands", "events"], invoked.OrderBy(x => x));
        Assert.Throws<ArgumentNullException>(() => ControlPlaneModelBuilderExtensions.UseMuleControlPlaneModel(null));
    }

    private static EntityFrameworkControlPlaneStore Store(ControlPlaneDbContext db) => new(
        db,
        Microsoft.Extensions.Options.Options.Create(new MuleControlPlaneServerOptions()),
        TimeProvider.System);

    private static DbContextOptions<ControlPlaneDbContext> Options(
        SqliteConnection connection,
        params IInterceptor[] interceptors)
    {
        var builder = new DbContextOptionsBuilder<ControlPlaneDbContext>().UseSqlite(connection);
        if (interceptors.Length > 0) builder.AddInterceptors(interceptors);
        return builder.Options;
    }

    private static async Task<ControlPlaneDbContext> CreateDatabaseAsync(SqliteConnection connection, params IInterceptor[] interceptors)
    {
        var db = new ControlPlaneDbContext(Options(connection, interceptors));
        await db.Database.EnsureCreatedAsync();
        return db;
    }

    private static T InvokeStatic<T>(string name, params object[] arguments)
    {
        var method = typeof(EntityFrameworkControlPlaneStore).GetMethods(BindingFlags.Static | BindingFlags.NonPublic)
            .Single(item => item.Name == name && item.GetParameters().Length == arguments.Length);
        return (T)method.Invoke(null, arguments);
    }

    private static T InvokeStaticByFirstParameter<T>(string name, object argument)
    {
        var method = typeof(EntityFrameworkControlPlaneStore).GetMethods(BindingFlags.Static | BindingFlags.NonPublic)
            .Single(item => item.Name == name && item.GetParameters()[0].ParameterType == argument.GetType());
        return (T)method.Invoke(null, [argument]);
    }

    private static async ValueTask InvokeInstanceAsync(object instance, string name, params object[] arguments)
    {
        var method = instance.GetType().GetMethods(BindingFlags.Instance | BindingFlags.NonPublic)
            .Single(item => item.Name == name && item.GetParameters().Length == arguments.Length);
        await (ValueTask)method.Invoke(instance, arguments)!;
    }

    private static ControlPlaneAgentIdentity Identity() => new()
    {
        ServiceId = ServiceId.From("store-concurrency"),
        Environment = EnvironmentId.From("tests"),
        InstanceId = InstanceId.From("store-concurrency-1")
    };

    private static ControlPlaneEventEnvelope Event(ControlPlaneAgentIdentity identity, long sequence) => new()
    {
        EventId = Ulid.NewUlid(),
        Agent = identity,
        Sequence = sequence,
        Kind = ControlPlaneEventKind.ActionCreated,
        PayloadType = ContractType.From("mule.created.v1"),
        OccurredOnUtc = DateTimeOffset.UtcNow,
        ActionId = Ulid.NewUlid(),
        ActionKey = ActionKey.From("store.action")
    };

    private static ControlPlaneCommandEnvelope Command(ControlPlaneAgentIdentity identity) => new()
    {
        CommandId = Ulid.NewUlid(),
        Kind = ControlPlaneCommandKind.CancelAction,
        ServiceId = identity.ServiceId,
        Environment = identity.Environment,
        PayloadType = ContractType.From("mule.cancel-action.v1"),
        CreatedOnUtc = DateTimeOffset.UtcNow
    };

    private static ControlPlaneCommandRecord Record(ControlPlaneCommandEnvelope value) => new()
    {
        CommandId = value.CommandId,
        ConcurrencyToken = Ulid.NewUlid(),
        ContractVersion = value.ContractVersion,
        Kind = value.Kind,
        ServiceId = value.ServiceId.Value,
        Environment = value.Environment.Value,
        TargetInstanceId = value.TargetInstanceId?.Value,
        PayloadType = value.PayloadType.Value,
        PayloadVersion = value.PayloadVersion,
        Payload = value.Payload.ToArray(),
        CreatedOnUtc = value.CreatedOnUtc,
        ExpiresOnUtc = value.ExpiresOnUtc,
        Status = ControlPlaneCommandStatus.Pending
    };

    private sealed class ThrowOnceSaveInterceptor(Exception exception) : SaveChangesInterceptor
    {
        private int _thrown;

        public override ValueTask<InterceptionResult<int>> SavingChangesAsync(
            DbContextEventData eventData,
            InterceptionResult<int> result,
            CancellationToken cancellationToken = default)
        {
            if (Interlocked.Exchange(ref _thrown, 1) == 0) throw exception;
            return ValueTask.FromResult(result);
        }
    }

    private sealed class PersistCommandThenFailInterceptor(DbContextOptions<ControlPlaneDbContext> cleanOptions) : SaveChangesInterceptor
    {
        private int _thrown;

        public override async ValueTask<InterceptionResult<int>> SavingChangesAsync(
            DbContextEventData eventData,
            InterceptionResult<int> result,
            CancellationToken cancellationToken = default)
        {
            if (Interlocked.Exchange(ref _thrown, 1) != 0) return result;
            var source = eventData.Context!.ChangeTracker.Entries<ControlPlaneCommandRecord>().Single().Entity;
            await using var winner = new ControlPlaneDbContext(cleanOptions);
            winner.Commands.Add(Record(new ControlPlaneCommandEnvelope
            {
                CommandId = source.CommandId,
                ContractVersion = source.ContractVersion,
                Kind = source.Kind,
                ServiceId = ServiceId.From(source.ServiceId),
                Environment = EnvironmentId.From(source.Environment),
                PayloadType = ContractType.From(source.PayloadType),
                PayloadVersion = source.PayloadVersion,
                Payload = source.Payload,
                CreatedOnUtc = source.CreatedOnUtc
            }));
            await winner.SaveChangesAsync(cancellationToken);
            throw new DbUpdateException("idempotency race");
        }
    }
}
