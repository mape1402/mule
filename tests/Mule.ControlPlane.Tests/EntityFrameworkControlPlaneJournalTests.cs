namespace Mule.ControlPlane.Tests;

using System.Text.Json;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Mule.Configuration;
using Mule.ControlPlane.Agent;
using Mule.EntityFrameworkCore;

public sealed class EntityFrameworkControlPlaneJournalTests
{
    [Fact]
    public async Task JournalCapturesDurableActionTransitionsAndAcknowledgesByEventId()
    {
        var databaseName = Guid.NewGuid().ToString();
        await using var provider = CreateProvider(options => options.UseInMemoryDatabase(databaseName));
        var action = Action();

        await using (var scope = provider.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<JournalDbContext>();
            await db.Database.EnsureCreatedAsync();
            db.Add(action);
            await db.SaveChangesAsync();
            action.Status = DurableActionStatus.Locked;
            action.LockedOnUtc = DateTimeOffset.UtcNow;
            await db.SaveChangesAsync();
            action.Status = DurableActionStatus.Completed;
            action.CompletedOnUtc = DateTimeOffset.UtcNow;
            action.TerminalOnUtc = action.CompletedOnUtc;
            await db.SaveChangesAsync();
        }

        var journal = provider.GetRequiredService<IControlPlaneJournal>();
        var entries = await journal.ReadPendingAsync(20);
        Assert.Equal(
            [ControlPlaneEventKind.ActionCreated, ControlPlaneEventKind.ExecutionStarted, ControlPlaneEventKind.AttemptStarted, ControlPlaneEventKind.ActionCompleted],
            entries.Select(x => x.Kind));
        Assert.All(entries, item =>
        {
            Assert.Equal(action.Id, item.ActionId);
            Assert.Equal(ServiceId.From("billing"), item.Agent.ServiceId);
            Assert.True(item.Sequence > 0);
        });

        await journal.AcknowledgeAsync(new ControlPlaneEventAck
        {
            AcceptedEventIds = entries.Take(2).Select(x => x.EventId).ToArray(),
            RejectedEventIds = entries.Skip(2).Select(x => x.EventId).ToArray()
        });

        Assert.Empty(await journal.ReadPendingAsync(20));
        var state = await journal.GetStateAsync();
        Assert.Equal(0, state.PendingEntries);
        Assert.Equal(entries.Max(x => x.Sequence), state.LastAcknowledgedSequence);
    }

    [Fact]
    public async Task JournalRollsBackWithTheDurableAction()
    {
        await using var connection = new SqliteConnection("Data Source=:memory:");
        await connection.OpenAsync();
        await using var provider = CreateProvider(options => options.UseSqlite(connection));

        await using (var scope = provider.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<JournalDbContext>();
            await db.Database.EnsureCreatedAsync();
            await using var transaction = await db.Database.BeginTransactionAsync();
            db.Add(Action());
            await db.SaveChangesAsync();
            Assert.Equal(1, await db.Set<MuleLifecycleJournalEntry>().CountAsync());
            await transaction.RollbackAsync();
        }

        await using (var scope = provider.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<JournalDbContext>();
            Assert.Equal(0, await db.Set<DurableAction>().CountAsync());
            Assert.Equal(0, await db.Set<MuleLifecycleJournalEntry>().CountAsync());
        }
    }

    [Fact]
    public async Task JournalStateReadsTheOldestPendingEntryOnSqlite()
    {
        await using var connection = new SqliteConnection("Data Source=:memory:");
        await connection.OpenAsync();
        await using var provider = CreateProvider(options => options.UseSqlite(connection));
        var createdOnUtc = DateTimeOffset.UtcNow.AddMinutes(-1);

        await using (var scope = provider.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<JournalDbContext>();
            await db.Database.EnsureCreatedAsync();
            var action = Action();
            action.CreatedOnUtc = createdOnUtc;
            db.Add(action);
            await db.SaveChangesAsync();
        }

        var state = await provider.GetRequiredService<IControlPlaneJournal>().GetStateAsync();

        Assert.Equal(1, state.PendingEntries);
        Assert.Equal(createdOnUtc.ToUnixTimeMilliseconds(), state.OldestPendingOnUtc?.ToUnixTimeMilliseconds());
    }

    [Fact]
    public async Task JournalCapturesRetryFailureCancellationAndReplayScheduling()
    {
        var databaseName = Guid.NewGuid().ToString();
        await using var provider = CreateProvider(options => options.UseInMemoryDatabase(databaseName));
        var failed = Action();
        var cancelled = Action();

        await using (var scope = provider.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<JournalDbContext>();
            await db.Database.EnsureCreatedAsync();
            db.AddRange(failed, cancelled);
            await db.SaveChangesAsync();

            failed.Status = DurableActionStatus.Locked;
            cancelled.Status = DurableActionStatus.Locked;
            await db.SaveChangesAsync();
            failed.Status = DurableActionStatus.Pending;
            failed.LastError = "temporary";
            failed.NextAttemptOnUtc = DateTimeOffset.UtcNow.AddMinutes(1);
            cancelled.Status = DurableActionStatus.Cancelled;
            cancelled.CancelledOnUtc = DateTimeOffset.UtcNow;
            await db.SaveChangesAsync();

            failed.Status = DurableActionStatus.Failed;
            failed.TerminalOnUtc = DateTimeOffset.UtcNow;
            db.Add(new MuleReplay
            {
                RequestId = Ulid.NewUlid(),
                SourceActionId = failed.Id,
                ReplayRootActionId = failed.Id,
                ReplayActionId = Ulid.NewUlid(),
                BranchId = Ulid.NewUlid(),
                ActionKey = failed.Key,
                Lane = failed.Lane,
                RequestedBy = "operator",
                RequestedOnUtc = DateTimeOffset.UtcNow,
                ScheduleOnUtc = DateTimeOffset.UtcNow
            });
            await db.SaveChangesAsync();
        }

        var entries = await provider.GetRequiredService<IControlPlaneJournal>().ReadPendingAsync(50);
        Assert.Contains(entries, x => x.ActionId == failed.Id && x.Kind == ControlPlaneEventKind.AttemptFailed);
        Assert.Contains(entries, x => x.ActionId == failed.Id && x.Kind == ControlPlaneEventKind.RetryScheduled);
        Assert.Contains(entries, x => x.ActionId == failed.Id && x.Kind == ControlPlaneEventKind.RetriesExhausted);
        Assert.Contains(entries, x => x.ActionId == cancelled.Id && x.Kind == ControlPlaneEventKind.ActionCancelled);
        var replayAccepted = Assert.Single(entries, x => x.ActionId == failed.Id && x.Kind == ControlPlaneEventKind.ReplayAccepted);
        using var replayPayload = JsonDocument.Parse(replayAccepted.Payload);
        Assert.Equal(failed.Id.ToString(), replayPayload.RootElement.GetProperty("sourceActionId").GetString());
        Assert.Equal(failed.Id.ToString(), replayPayload.RootElement.GetProperty("replayRootActionId").GetString());
        Assert.Equal(0, replayPayload.RootElement.GetProperty("replaySequence").GetInt32());
    }

    [Fact]
    public async Task JournalPreservesExtensionPayloadTypesAndSupportsLegacyRows()
    {
        var databaseName = Guid.NewGuid().ToString();
        await using var provider = CreateProvider(options => options.UseInMemoryDatabase(databaseName));
        await using (var scope = provider.CreateAsyncScope())
            await scope.ServiceProvider.GetRequiredService<JournalDbContext>().Database.EnsureCreatedAsync();
        var journal = provider.GetRequiredService<IControlPlaneJournal>();
        var extensionType = ContractType.From("mule.scheduling.schedule.changed.v1");

        await journal.AppendAsync(new ControlPlaneEventEnvelope
        {
            EventId = Ulid.NewUlid(),
            Agent = Identity(),
            Kind = ControlPlaneEventKind.Extension,
            PayloadType = extensionType,
            OccurredOnUtc = DateTimeOffset.UtcNow
        });

        var extension = Assert.Single(await journal.ReadPendingAsync(10));
        Assert.Equal(extensionType, extension.PayloadType);

        await journal.AcknowledgeAsync(new ControlPlaneEventAck { AcceptedEventIds = [extension.EventId] });
        await using (var scope = provider.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<JournalDbContext>();
            db.Add(new MuleLifecycleJournalEntry
            {
                EventId = Ulid.NewUlid(),
                Sequence = DateTimeOffset.UtcNow.UtcTicks,
                ServiceId = "billing",
                Environment = "test",
                InstanceId = "billing-1",
                Kind = Mule.Lifecycle.MuleLifecycleEventKind.ActionCreated,
                OccurredOnUtc = DateTimeOffset.UtcNow,
                Payload = [],
                Metadata = "{}"
            });
            await db.SaveChangesAsync();
        }

        var legacy = Assert.Single(await journal.ReadPendingAsync(10));
        Assert.Equal(ContractType.From("mule.actioncreated.v1"), legacy.PayloadType);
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

    private static ControlPlaneAgentIdentity Identity() => new()
    {
        ServiceId = ServiceId.From("billing"),
        Environment = EnvironmentId.From("test"),
        InstanceId = InstanceId.From("billing-1"),
        ApplicationVersion = "3.0.0"
    };

    private static DurableAction Action() => new()
    {
        Key = ActionKey.From("billing.capture"),
        Lane = "payments",
        Payload = "{}",
        PayloadType = "BillingPayload",
        Status = DurableActionStatus.Pending,
        CreatedOnUtc = DateTimeOffset.UtcNow
    };

    private sealed class JournalDbContext(DbContextOptions<JournalDbContext> options) : DbContext(options);
}
