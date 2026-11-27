namespace Mule.Scheduling.EntityFrameworkCore.Tests;

using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Mule.Configuration;
using Mule.Scheduling;

public sealed class EntityFrameworkSchedulingStorageTests : IAsyncLifetime
{
    private static readonly DateTimeOffset Now = new(2026, 11, 27, 18, 0, 0, TimeSpan.Zero);
    private const string ConnectionString = "Data Source=MuleSchedulingStorageTests;Mode=Memory;Cache=Shared";
    private readonly SqliteConnection _connection = new(ConnectionString);
    private readonly CompletionRaceInterceptor _completionRace = new();
    private ServiceProvider _provider;

    public async Task InitializeAsync()
    {
        await _connection.OpenAsync();
        var services = new ServiceCollection();
        services.AddDbContext<TestDbContext>(options => options
            .UseSqlite(ConnectionString)
            .AddInterceptors(_completionRace));
        services.AddMule(mule => mule
            .UseEntityFrameworkCore<TestDbContext>()
            .UseScheduling(scheduling => scheduling
                .AddTask<TestTask>()
                .UseEntityFrameworkCore<TestDbContext>(options => options
                    .ConfigureSchedules(entity => entity.Property(x => x.Cron).HasMaxLength(72))
                    .ConfigureOccurrences(entity => entity.Property(x => x.CorrelationId).HasMaxLength(80)))));
        _provider = services.BuildServiceProvider();
        await using var scope = _provider.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<TestDbContext>().Database.EnsureCreatedAsync();
    }

    public async Task DisposeAsync()
    {
        if (_provider != null) await _provider.DisposeAsync();
        await _connection.DisposeAsync();
    }

    [Fact]
    public async Task ModelIsComposedAutomaticallyAndHostOverridesAreApplied()
    {
        await using var scope = _provider.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<TestDbContext>();

        var schedule = context.Model.FindEntityType(typeof(MuleSchedule));
        var occurrence = context.Model.FindEntityType(typeof(MuleTaskOccurrence));

        Assert.NotNull(context.Model.FindEntityType(typeof(DurableAction)));
        Assert.Equal(72, schedule!.FindProperty(nameof(MuleSchedule.Cron))!.GetMaxLength());
        Assert.Equal(80, occurrence!.FindProperty(nameof(MuleTaskOccurrence.CorrelationId))!.GetMaxLength());
        Assert.True(schedule.FindIndex(schedule.FindProperty(nameof(MuleSchedule.Name))!)!.IsUnique);
        Assert.True(occurrence.FindIndex(occurrence.FindProperty(nameof(MuleTaskOccurrence.Name))!)!.IsUnique);
    }

    [Fact]
    public async Task SchedulingStorageParticipatesInTheHostTransaction()
    {
        var occurrence = CreateOccurrence("transaction.rollback");
        await using (var scope = _provider.CreateAsyncScope())
        {
            var context = scope.ServiceProvider.GetRequiredService<TestDbContext>();
            var storage = scope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
            await using var transaction = await context.Database.BeginTransactionAsync();
            await storage.AddOccurrenceAsync(occurrence);
            await transaction.RollbackAsync();
        }

        await using var verification = _provider.CreateAsyncScope();
        Assert.Null(await verification.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>()
            .FindOccurrenceAsync(occurrence.Id));
    }

    [Fact]
    public async Task ScheduleUpsertKeepsIdentityAndIncrementsRevision()
    {
        await using var scope = _provider.CreateAsyncScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        var first = await storage.UpsertScheduleAsync(CreateSchedule("upsert"));
        var update = CreateSchedule("upsert");
        update.Cron = "0 2 * * *";

        var second = await storage.UpsertScheduleAsync(update);

        Assert.Equal(first.Id, second.Id);
        Assert.Equal(2, second.Revision);
        Assert.Equal("0 2 * * *", (await storage.FindScheduleAsync(MuleTaskName.From("upsert")))!.Cron);
    }

    [Fact]
    public async Task TwoReplicasCannotClaimTheSameScheduleOrOccurrence()
    {
        Ulid occurrenceId;
        await using (var setup = _provider.CreateAsyncScope())
        {
            var storage = setup.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
            await storage.UpsertScheduleAsync(CreateSchedule("replica.schedule"));
            occurrenceId = (await storage.AddOccurrenceAsync(CreateOccurrence("replica.occurrence"))).Id;
        }

        await using var firstScope = _provider.CreateAsyncScope();
        await using var secondScope = _provider.CreateAsyncScope();
        var first = firstScope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        var second = secondScope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();

        Assert.Single(await first.ClaimDueSchedulesAsync(Now, "first", 10, TimeSpan.FromMinutes(1)));
        Assert.Empty(await second.ClaimDueSchedulesAsync(Now, "second", 10, TimeSpan.FromMinutes(1)));
        var occurrence = Assert.Single(await first.ClaimPendingOccurrencesAsync(Now, "first", 10, TimeSpan.FromMinutes(1)));
        Assert.Equal(occurrenceId, occurrence.Id);
        Assert.Empty(await second.ClaimPendingOccurrencesAsync(Now, "second", 10, TimeSpan.FromMinutes(1)));
    }

    [Fact]
    public async Task OccurrenceLifecyclePreservesCompletionAgainstLateEnqueueLink()
    {
        await using var scope = _provider.CreateAsyncScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        var occurrence = await storage.AddOccurrenceAsync(CreateOccurrence("fast"));
        var claimed = Assert.Single(await storage.ClaimPendingOccurrencesAsync(Now, "replica", 1, TimeSpan.FromMinutes(1)));
        var actionId = Ulid.NewUlid();

        await storage.MarkOccurrenceRunningAsync(occurrence.Id, actionId, Now);
        await storage.MarkOccurrenceCompletedAsync(occurrence.Id, Now);
        Assert.True(await storage.MarkOccurrenceEnqueuedAsync(occurrence.Id, claimed.ClaimToken!.Value, actionId, Now));

        var stored = await storage.FindOccurrenceAsync(occurrence.Id);
        Assert.Equal(MuleTaskOccurrenceStatus.Completed, stored!.Status);
        Assert.Equal(actionId, stored.ActionId);
    }

    [Fact]
    public async Task CompletionRetriesWhenTheEnqueueLinkChangesConcurrencyToken()
    {
        Ulid occurrenceId;
        Ulid claimToken;
        var actionId = Ulid.NewUlid();
        await using (var setup = _provider.CreateAsyncScope())
        {
            var storage = setup.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
            occurrenceId = (await storage.AddOccurrenceAsync(CreateOccurrence("completion-race"))).Id;
            var claimed = Assert.Single(await storage.ClaimPendingOccurrencesAsync(
                Now, "replica", 1, TimeSpan.FromMinutes(1)));
            claimToken = claimed.ClaimToken!.Value;
            await storage.MarkOccurrenceRunningAsync(occurrenceId, actionId, Now);
        }

        await using var completionScope = _provider.CreateAsyncScope();
        await using var enqueueScope = _provider.CreateAsyncScope();
        var completion = completionScope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        var enqueue = enqueueScope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        _completionRace.Arm();

        var completionTask = completion.MarkOccurrenceCompletedAsync(occurrenceId, Now.AddSeconds(1)).AsTask();
        await _completionRace.WaitUntilSavingAsync();
        Assert.True(await enqueue.MarkOccurrenceEnqueuedAsync(
            occurrenceId, claimToken, actionId, Now.AddSeconds(1)));
        _completionRace.Release();
        await completionTask;

        await using var verification = _provider.CreateAsyncScope();
        var stored = await verification.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>()
            .FindOccurrenceAsync(occurrenceId);
        Assert.Equal(MuleTaskOccurrenceStatus.Completed, stored!.Status);
        Assert.Equal(actionId, stored.ActionId);
    }

    [Fact]
    public async Task TerminalOccurrenceCannotRegressToAnActiveState()
    {
        await using var scope = _provider.CreateAsyncScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        var occurrence = await storage.AddOccurrenceAsync(CreateOccurrence("terminal"));
        var actionId = Ulid.NewUlid();
        await storage.MarkOccurrenceCompletedAsync(occurrence.Id, Now);

        await storage.MarkOccurrenceRunningAsync(occurrence.Id, actionId, Now.AddMinutes(1));
        await storage.MarkOccurrenceRetryingAsync(occurrence.Id, actionId, "late retry", Now.AddMinutes(1));
        await storage.MarkOccurrenceFailedAsync(occurrence.Id, "late failure", Now.AddMinutes(1));

        var stored = await storage.FindOccurrenceAsync(occurrence.Id);
        Assert.Equal(MuleTaskOccurrenceStatus.Completed, stored!.Status);
        Assert.Equal(Now, stored.CompletedOnUtc);
        Assert.Null(stored.LastError);
    }

    [Fact]
    public async Task CleanupDeletesOnlyOldTerminalOccurrencesInBatches()
    {
        await using var scope = _provider.CreateAsyncScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        var old = await storage.AddOccurrenceAsync(CreateOccurrence("old", Now.AddDays(-10)));
        var active = await storage.AddOccurrenceAsync(CreateOccurrence("active", Now.AddDays(-10)));
        await storage.MarkOccurrenceFailedAsync(old.Id, "failure", Now.AddDays(-9));

        Assert.Equal(1, await storage.CleanOccurrencesAsync(Now.AddDays(-1), 1));
        Assert.Null(await storage.FindOccurrenceAsync(old.Id));
        Assert.NotNull(await storage.FindOccurrenceAsync(active.Id));
    }

    [Fact]
    public async Task IdempotentNamesRejectAChangedTaskKey()
    {
        await using var scope = _provider.CreateAsyncScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        await storage.AddOccurrenceAsync(CreateOccurrence("identity"));
        var conflict = CreateOccurrence("identity");
        conflict.TaskKey = MuleTaskKey.From("tests.other.v1");

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await storage.AddOccurrenceAsync(conflict));
    }

    private static MuleSchedule CreateSchedule(string name) => new()
    {
        Name = MuleTaskName.From(name),
        TaskKey = TestTask.Key,
        Cron = "* * * * *",
        NextOccurrenceOnUtc = Now,
        CreatedOnUtc = Now,
        UpdatedOnUtc = Now
    };

    private static MuleTaskOccurrence CreateOccurrence(string name, DateTimeOffset? timestamp = null) => new()
    {
        Name = MuleTaskName.From(name),
        TaskKey = TestTask.Key,
        ScheduledOnUtc = timestamp ?? Now,
        NotBeforeUtc = timestamp ?? Now,
        CreatedOnUtc = timestamp ?? Now,
        UpdatedOnUtc = timestamp ?? Now
    };

    private sealed class TestTask : IMuleTask
    {
        public static MuleTaskKey Key => MuleTaskKey.From("tests.ef-task.v1");
        public ValueTask ExecuteAsync(MuleTaskContext context, CancellationToken cancellationToken) => ValueTask.CompletedTask;
    }

    private sealed class TestDbContext(DbContextOptions<TestDbContext> options) : DbContext(options);

    private sealed class CompletionRaceInterceptor : SaveChangesInterceptor
    {
        private TaskCompletionSource _entered = NewSignal();
        private TaskCompletionSource _release = NewSignal();
        private int _armed;

        public void Arm()
        {
            _entered = NewSignal();
            _release = NewSignal();
            Volatile.Write(ref _armed, 1);
        }

        public Task WaitUntilSavingAsync() => _entered.Task.WaitAsync(TimeSpan.FromSeconds(10));

        public void Release() => _release.TrySetResult();

        public override async ValueTask<InterceptionResult<int>> SavingChangesAsync(
            DbContextEventData eventData,
            InterceptionResult<int> result,
            CancellationToken cancellationToken = default)
        {
            var isCompletion = eventData.Context?.ChangeTracker.Entries<MuleTaskOccurrence>()
                .Any(entry => entry.State == EntityState.Modified
                    && entry.Entity.Status == MuleTaskOccurrenceStatus.Completed) == true;
            if (!isCompletion || Interlocked.Exchange(ref _armed, 0) == 0)
                return result;

            _entered.TrySetResult();
            await _release.Task.WaitAsync(cancellationToken);
            return result;
        }

        private static TaskCompletionSource NewSignal()
            => new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}
