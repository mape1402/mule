namespace Mule.ControlPlane.Tests;

using System.Reflection;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Mule.Configuration;
using Mule.ControlPlane.Agent;
using Mule.ControlPlane.Agent.EntityFrameworkCore;
using Mule.EntityFrameworkCore;
using Mule.Lifecycle;

public sealed class EntityFrameworkControlPlaneEdgeTests
{
    [Fact]
    public async Task JournalMapperRoundTripsOptionalValuesAndDispatchIdentity()
    {
        var original = Event(0) with
        {
            Payload = null,
            ActionKey = default,
            Metadata = new Dictionary<string, string> { ["tenant"] = "north" }
        };
        var entry = EntityFrameworkControlPlaneJournalMapper.ToEntry(original);

        Assert.True(entry.Sequence > 0);
        var restored = EntityFrameworkControlPlaneJournalMapper.ToEnvelope(entry);
        Assert.Equal(original.Agent, restored.Agent);
        Assert.Equal(default, restored.ActionKey);
        Assert.Empty(restored.Payload);
        Assert.Equal("north", restored.Metadata["tenant"]);

        entry.Metadata = null;
        entry.ActionKey = "billing.capture";
        var dispatching = Identity() with { InstanceId = InstanceId.From("replica-2") };
        restored = EntityFrameworkControlPlaneJournalMapper.ToEnvelope(entry, dispatching);
        Assert.Same(dispatching, restored.Agent);
        Assert.Equal(ActionKey.From("billing.capture"), restored.ActionKey);
        Assert.Empty(restored.Metadata);

        entry.Metadata = " ";
        restored = EntityFrameworkControlPlaneJournalMapper.ToEnvelope(entry);
        Assert.Empty(restored.Metadata);

        entry.Metadata = "null";
        entry.Payload = null;
        restored = EntityFrameworkControlPlaneJournalMapper.ToEnvelope(entry);
        Assert.Null(restored.Metadata);
        Assert.Empty(restored.Payload);

        var sequenced = EntityFrameworkControlPlaneJournalMapper.ToEntry(Event(42));
        Assert.Equal(42, sequenced.Sequence);
    }

    [Fact]
    public async Task JournalHandlesMissingAcknowledgementsAndDirectAppend()
    {
        await using var provider = CreateInMemoryProvider();
        await EnsureCreatedAsync(provider);
        var journal = provider.GetRequiredService<IControlPlaneJournal>();
        var appended = await journal.AppendAsync(Event(0));

        await journal.AcknowledgeAsync(new ControlPlaneEventAck());
        await journal.AcknowledgeAsync(new ControlPlaneEventAck { AcceptedEventIds = [Ulid.NewUlid()] });
        Assert.Single(await journal.ReadPendingAsync(0));

        await journal.AcknowledgeAsync(new ControlPlaneEventAck { AcceptedEventIds = [appended.EventId] });
        Assert.Empty(await journal.ReadPendingAsync(10));
        await journal.AcknowledgeAsync(new ControlPlaneEventAck { AcceptedEventIds = [appended.EventId] });
        Assert.Equal(appended.Sequence, (await journal.GetStateAsync()).LastAcknowledgedSequence);
        await Assert.ThrowsAsync<ArgumentNullException>(() => journal.AppendAsync(null).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => journal.AcknowledgeAsync(null).AsTask());
    }

    [Fact]
    public async Task JournalKeepsTheHighestAcknowledgedSequence()
    {
        await using var provider = CreateInMemoryProvider();
        await EnsureCreatedAsync(provider);
        var journal = provider.GetRequiredService<IControlPlaneJournal>();
        var lower = await journal.AppendAsync(Event(10));
        var higher = await journal.AppendAsync(Event(20));

        await journal.AcknowledgeAsync(new ControlPlaneEventAck { AcceptedEventIds = [higher.EventId] });
        await journal.AcknowledgeAsync(new ControlPlaneEventAck { RejectedEventIds = [lower.EventId] });

        Assert.Equal(20, (await journal.GetStateAsync()).LastAcknowledgedSequence);
    }

    [Fact]
    public async Task InterceptorCapturesSynchronousReplayCancellationAndInvalidMetadata()
    {
        await using var provider = CreateInMemoryProvider();
        await EnsureCreatedAsync(provider);
        var action = Action();
        action.Metadata = "not-json";
        var replay = new MuleReplay
        {
            RequestId = Ulid.NewUlid(),
            SourceActionId = action.Id,
            ReplayRootActionId = action.Id,
            ReplayActionId = Ulid.NewUlid(),
            BranchId = Ulid.NewUlid(),
            ActionKey = action.Key,
            Lane = action.Lane,
            RequestedBy = "operator",
            RequestedOnUtc = DateTimeOffset.UtcNow,
            ScheduleOnUtc = DateTimeOffset.UtcNow
        };

        using (var scope = provider.CreateScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<JournalDbContext>();
            db.AddRange(action, replay);
            db.SaveChanges();
            action.Payload = "updated";
            db.SaveChanges();
            replay.Status = MuleReplayStatus.Cancelled;
            replay.CancelledOnUtc = DateTimeOffset.UtcNow;
            db.SaveChanges();
        }

        var events = await provider.GetRequiredService<IControlPlaneJournal>().ReadPendingAsync(20);
        Assert.Contains(events, item => item.Kind == ControlPlaneEventKind.ActionCreated && item.Metadata.Count == 0);
        Assert.Contains(events, item => item.Kind == ControlPlaneEventKind.ReplayAccepted);
        Assert.Contains(events, item => item.Kind == ControlPlaneEventKind.ActionCancelled && item.ActionId == replay.ReplayActionId);
    }

    [Fact]
    public async Task FailedSaveDetachesTheUncommittedJournalEntry()
    {
        await using var connection = new SqliteConnection("Data Source=:memory:");
        await connection.OpenAsync();
        await using var provider = CreateProvider(options => options.UseSqlite(connection));
        await EnsureCreatedAsync(provider);
        var action = Action();

        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<JournalDbContext>();
        db.Add(action);
        await db.SaveChangesAsync();
        db.ChangeTracker.Clear();
        var duplicate = Action();
        duplicate.Id = action.Id;
        db.Add(duplicate);

        await Assert.ThrowsAsync<DbUpdateException>(() => db.SaveChangesAsync());
        Assert.DoesNotContain(db.ChangeTracker.Entries<MuleLifecycleJournalEntry>(), entry => entry.State == EntityState.Added);
    }

    [Fact]
    public async Task FailedSynchronousSaveDetachesTheUncommittedJournalEntry()
    {
        using var connection = new SqliteConnection("Data Source=:memory:");
        connection.Open();
        using var provider = CreateProvider(options => options.UseSqlite(connection));
        await EnsureCreatedAsync(provider);
        var action = Action();

        using var scope = provider.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<JournalDbContext>();
        db.Add(action);
        db.SaveChanges();
        db.ChangeTracker.Clear();
        var duplicate = Action();
        duplicate.Id = action.Id;
        db.Add(duplicate);

        Assert.Throws<DbUpdateException>(() => db.SaveChanges());
        Assert.DoesNotContain(db.ChangeTracker.Entries<MuleLifecycleJournalEntry>(), entry => entry.State == EntityState.Added);
    }

    [Fact]
    public async Task InterceptorCoversTimestampFallbacksAndIgnoredTransitions()
    {
        await using var provider = CreateInMemoryProvider();
        await EnsureCreatedAsync(provider);
        var started = Action();
        var currentTime = Action();
        var retried = Action();
        var completedFromTerminal = Action();
        var completedFromClock = Action();
        var failedFromClock = Action();
        var cancelledFromTerminal = Action();
        var cancelledFromClock = Action();
        var pendingWithoutLock = Action();
        var unknown = Action();

        await using (var scope = provider.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<JournalDbContext>();
            db.AddRange(started, currentTime, retried, completedFromTerminal, completedFromClock,
                failedFromClock, cancelledFromTerminal, cancelledFromClock, pendingWithoutLock, unknown);
            await db.SaveChangesAsync();

            started.Status = DurableActionStatus.Locked;
            started.StartedOnUtc = DateTimeOffset.UtcNow.AddMinutes(-2);
            currentTime.Status = DurableActionStatus.Locked;
            retried.Status = DurableActionStatus.Locked;
            completedFromTerminal.Status = DurableActionStatus.Completed;
            completedFromTerminal.TerminalOnUtc = DateTimeOffset.UtcNow.AddMinutes(-1);
            completedFromClock.Status = DurableActionStatus.Completed;
            failedFromClock.Status = DurableActionStatus.Failed;
            cancelledFromTerminal.Status = DurableActionStatus.Cancelled;
            cancelledFromTerminal.TerminalOnUtc = DateTimeOffset.UtcNow;
            cancelledFromClock.Status = DurableActionStatus.Cancelled;
            pendingWithoutLock.Status = DurableActionStatus.Failed;
            unknown.Status = (DurableActionStatus)999;
            await db.SaveChangesAsync();

            retried.Status = DurableActionStatus.Pending;
            pendingWithoutLock.Status = DurableActionStatus.Pending;
            started.Payload = "unchanged-status";
            await db.SaveChangesAsync();
            await db.SaveChangesAsync();
        }

        var events = await provider.GetRequiredService<IControlPlaneJournal>().ReadPendingAsync(100);
        Assert.Contains(events, item => item.ActionId == retried.Id && item.Kind == ControlPlaneEventKind.AttemptFailed);
        Assert.Contains(events, item => item.ActionId == completedFromTerminal.Id && item.Kind == ControlPlaneEventKind.ActionCompleted);
        Assert.Contains(events, item => item.ActionId == completedFromClock.Id && item.Kind == ControlPlaneEventKind.ActionCompleted);
        Assert.Contains(events, item => item.ActionId == failedFromClock.Id && item.Kind == ControlPlaneEventKind.RetriesExhausted);
        Assert.Contains(events, item => item.ActionId == cancelledFromTerminal.Id && item.Kind == ControlPlaneEventKind.ActionCancelled);
        Assert.Contains(events, item => item.ActionId == cancelledFromClock.Id && item.Kind == ControlPlaneEventKind.ActionCancelled);
        Assert.DoesNotContain(events, item => item.ActionId == pendingWithoutLock.Id && item.Kind == ControlPlaneEventKind.RetryScheduled);
    }

    [Fact]
    public async Task InterceptorIgnoresNonCancellationReplayChanges()
    {
        await using var provider = CreateInMemoryProvider();
        await EnsureCreatedAsync(provider);
        var action = Action();
        var replay = Replay(action);

        await using (var scope = provider.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<JournalDbContext>();
            db.AddRange(action, replay);
            await db.SaveChangesAsync();
            replay.RequestedBy = "updated";
            await db.SaveChangesAsync();
            replay.Status = MuleReplayStatus.Cancelled;
            await db.SaveChangesAsync();
            replay.RequestedBy = "updated-again";
            await db.SaveChangesAsync();
        }

        var events = await provider.GetRequiredService<IControlPlaneJournal>().ReadPendingAsync(100);
        Assert.Single(events.Where(item => item.ActionId == replay.ReplayActionId && item.Kind == ControlPlaneEventKind.ActionCancelled));
    }

    [Fact]
    public void InterceptorValidatesDependenciesAndNullContextDefenses()
    {
        var options = Options.Create(new MuleControlPlaneAgentOptions { Identity = Identity() });
        Assert.Throws<InvalidOperationException>(() => new ControlPlaneJournalSaveChangesInterceptor(null, new ControlPlaneJournalSignal()));
        Assert.Throws<InvalidOperationException>(() => new ControlPlaneJournalSaveChangesInterceptor(
            Options.Create(new MuleControlPlaneAgentOptions()),
            new ControlPlaneJournalSignal()));
        Assert.Throws<ArgumentNullException>(() => new ControlPlaneJournalSaveChangesInterceptor(options, null));

        var interceptor = new ControlPlaneJournalSaveChangesInterceptor(options, new ControlPlaneJournalSignal());
        InvokePrivate(interceptor, "Capture", null);
        InvokePrivateStatic(typeof(ControlPlaneJournalSaveChangesInterceptor), "DetachPendingJournalEntries", null);
    }

    [Fact]
    public async Task PersistedObserverSkipsInterceptedEventsAndJournalsExtensionEvents()
    {
        await using var provider = CreateInMemoryProvider();
        await EnsureCreatedAsync(provider);
        var observer = Assert.Single(provider.GetServices<IMuleLifecycleSubscriber>()
            .OfType<PersistedControlPlaneLifecycleObserver>());
        await observer.OnEventAsync(new MuleLifecycleEvent
        {
            Kind = MuleLifecycleEventKind.ActionCreated,
            ActionId = Ulid.NewUlid(),
            ActionKey = ActionKey.From("test.action"),
            OccurredOnUtc = DateTimeOffset.UtcNow
        });
        Assert.Empty(await provider.GetRequiredService<IControlPlaneJournal>().ReadPendingAsync(10));

        var actionId = Ulid.NewUlid();
        await observer.OnEventAsync(new MuleLifecycleEvent
        {
            Kind = MuleLifecycleEventKind.ActionProgress,
            ActionId = actionId,
            ActionKey = ActionKey.From("test.action"),
            OccurredOnUtc = DateTimeOffset.UtcNow,
            Payload = new { Percent = 50 }
        });
        var forwarded = Assert.Single(await provider.GetRequiredService<IControlPlaneJournal>().ReadPendingAsync(10));
        Assert.Equal(ControlPlaneEventKind.ActionProgress, forwarded.Kind);
        Assert.Equal(actionId, forwarded.ActionId);
        Assert.Throws<ArgumentNullException>(() => observer.OnEventAsync(null));

        var options = Options.Create(new MuleControlPlaneAgentOptions { Identity = Identity() });
        var signal = new ControlPlaneJournalSignal();
        Assert.Throws<ArgumentNullException>(() => new PersistedControlPlaneLifecycleObserver(null, signal, options));
        Assert.Throws<ArgumentNullException>(() => new PersistedControlPlaneLifecycleObserver(
            provider.GetRequiredService<IControlPlaneJournal>(), null, options));
        Assert.Throws<InvalidOperationException>(() => new PersistedControlPlaneLifecycleObserver(
            provider.GetRequiredService<IControlPlaneJournal>(), signal, null));
    }

    [Fact]
    public void JournalConstructorValidatesDependencies()
    {
        var options = Options.Create(new MuleControlPlaneAgentOptions { Identity = Identity() });
        Assert.Throws<ArgumentNullException>(() => new EntityFrameworkControlPlaneJournal<JournalDbContext>(null, options));
        var services = new ServiceCollection().BuildServiceProvider();
        Assert.Throws<InvalidOperationException>(() => new EntityFrameworkControlPlaneJournal<JournalDbContext>(
            services.GetRequiredService<IServiceScopeFactory>(), null));
    }

    private static ServiceProvider CreateProvider(Action<DbContextOptionsBuilder> configure)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbContext<JournalDbContext>(configure);
        services.AddMule(mule => mule
            .UseEntityFrameworkCore<JournalDbContext>()
            .UseControlPlaneAgent(options => options.Identity = Identity(), agent =>
                agent.UseEntityFrameworkCoreJournal<JournalDbContext>()));
        return services.BuildServiceProvider();
    }

    private static ServiceProvider CreateInMemoryProvider()
    {
        var databaseName = Guid.NewGuid().ToString();
        return CreateProvider(options => options.UseInMemoryDatabase(databaseName));
    }

    private static async Task EnsureCreatedAsync(IServiceProvider provider)
    {
        await using var scope = provider.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<JournalDbContext>().Database.EnsureCreatedAsync();
    }

    private static DurableAction Action() => new()
    {
        Key = ActionKey.From("billing.capture"),
        Lane = "payments",
        Payload = "{}",
        PayloadType = "BillingPayload",
        Status = DurableActionStatus.Pending,
        CreatedOnUtc = DateTimeOffset.UtcNow
    };

    private static MuleReplay Replay(DurableAction action) => new()
    {
        RequestId = Ulid.NewUlid(),
        SourceActionId = action.Id,
        ReplayRootActionId = action.Id,
        ReplayActionId = Ulid.NewUlid(),
        BranchId = Ulid.NewUlid(),
        ActionKey = action.Key,
        Lane = action.Lane,
        RequestedBy = "operator",
        RequestedOnUtc = DateTimeOffset.UtcNow,
        ScheduleOnUtc = DateTimeOffset.UtcNow
    };

    private static void InvokePrivate(object instance, string method, object argument)
        => instance.GetType().GetMethod(method, BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(instance, [argument]);

    private static void InvokePrivateStatic(Type type, string method, object argument)
        => type.GetMethod(method, BindingFlags.Static | BindingFlags.NonPublic)!.Invoke(null, [argument]);

    private static ControlPlaneEventEnvelope Event(long sequence) => new()
    {
        EventId = Ulid.NewUlid(),
        Sequence = sequence,
        Agent = Identity(),
        Kind = ControlPlaneEventKind.ActionCreated,
        PayloadType = ContractType.From("mule.actioncreated.v1"),
        OccurredOnUtc = DateTimeOffset.UtcNow,
        ActionId = Ulid.NewUlid(),
        ActionKey = ActionKey.From("billing.capture")
    };

    private static ControlPlaneAgentIdentity Identity() => new()
    {
        ServiceId = ServiceId.From("billing"),
        Environment = EnvironmentId.From("test"),
        InstanceId = InstanceId.From("billing-1")
    };

    private sealed class JournalDbContext(DbContextOptions<JournalDbContext> options) : DbContext(options);
}
