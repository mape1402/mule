namespace Mule.Scheduling.EntityFrameworkCore.Tests;

using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Mule.Configuration;
using Mule.Scheduling;
using Mule.Scheduling.EntityFrameworkCore;

public sealed class EntityFrameworkSchedulingStorageTests : IAsyncLifetime
{
    private static readonly DateTimeOffset Now = new(2026, 11, 27, 18, 0, 0, TimeSpan.Zero);
    private const string ConnectionString = "Data Source=MuleSchedulingStorageTests;Mode=Memory;Cache=Shared";
    private readonly SqliteConnection _connection = new(ConnectionString);
    private readonly CompletionRaceInterceptor _completionRace = new();
    private readonly SaveRaceInterceptor _saveRace = new();
    private readonly ForcedConcurrencyInterceptor _forcedConcurrency = new();
    private ServiceProvider _provider;

    public async Task InitializeAsync()
    {
        await _connection.OpenAsync();
        var services = new ServiceCollection();
        services.AddDbContext<TestDbContext>(options => options
            .UseSqlite(ConnectionString)
            .AddInterceptors(_completionRace, _saveRace, _forcedConcurrency));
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
        Assert.Equal(128, schedule.FindProperty(nameof(MuleSchedule.Tenant))!.GetMaxLength());
        Assert.Equal(128, occurrence.FindProperty(nameof(MuleTaskOccurrence.Resource))!.GetMaxLength());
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
        var stored = await storage.FindScheduleAsync(MuleTaskName.From("upsert"));
        Assert.Equal("0 2 * * *", stored!.Cron);
        Assert.Equal(TenantKey.From("tenant:north"), stored.Tenant);
        Assert.Equal(ResourceKey.From("scheduling"), stored.Resource);
    }

    [Fact]
    public async Task ScheduleStateQueriesAndDeletionRespectActiveOccurrences()
    {
        await using var scope = _provider.CreateAsyncScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        var schedule = await storage.UpsertScheduleAsync(CreateSchedule("state"));

        Assert.Equal(Now, await storage.GetNextScheduleOnUtcAsync(Now));
        var paused = await storage.UpdateScheduleStateAsync(
            schedule.Name, MuleScheduleStatus.Paused, null, Now.AddMinutes(1));
        Assert.Equal(MuleScheduleStatus.Paused, paused.Status);
        Assert.Equal(2, paused.Revision);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await storage.UpdateScheduleStateAsync(
            MuleTaskName.From("missing"), MuleScheduleStatus.Paused, null, Now));
        Assert.False(await storage.DeleteScheduleAsync(MuleTaskName.From("missing")));

        var occurrence = CreateOccurrence("state-active");
        occurrence.ScheduleId = schedule.Id;
        occurrence = await storage.AddOccurrenceAsync(occurrence);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await storage.DeleteScheduleAsync(schedule.Name));
        await storage.MarkOccurrenceFailedAsync(occurrence.Id, "expected", Now.AddMinutes(2));
        Assert.True(await storage.DeleteScheduleAsync(schedule.Name));
        Assert.False(await storage.DeleteScheduleAsync(schedule.Name));
    }

    [Fact]
    public async Task OccurrenceLeaseAndLifecycleTransitionsPersistEveryState()
    {
        await using var scope = _provider.CreateAsyncScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        var occurrence = await storage.AddOccurrenceAsync(CreateOccurrence("lifecycle"));
        Assert.Equal(occurrence.Id, (await storage.AddOccurrenceAsync(CreateOccurrence("lifecycle"))).Id);
        Assert.Equal(Now, await storage.GetNextOccurrenceOnUtcAsync(Now));

        var claimed = Assert.Single(await storage.ClaimPendingOccurrencesAsync(
            Now, "replica", 0, TimeSpan.FromMinutes(1)));
        Assert.False(await storage.ReleaseOccurrenceAsync(
            occurrence.Id, Ulid.NewUlid(), Now.AddMinutes(1), "wrong", Now));
        Assert.True(await storage.ReleaseOccurrenceAsync(
            occurrence.Id, claimed.ClaimToken!.Value, Now.AddMinutes(1), "retry", Now));
        Assert.Equal(Now.AddMinutes(1), await storage.GetNextOccurrenceOnUtcAsync(Now));

        claimed = Assert.Single(await storage.ClaimPendingOccurrencesAsync(
            Now.AddMinutes(1), "replica", 1, TimeSpan.FromMinutes(1)));
        var actionId = Ulid.NewUlid();
        Assert.False(await storage.MarkOccurrenceEnqueuedAsync(
            occurrence.Id, Ulid.NewUlid(), actionId, Now.AddMinutes(1)));
        Assert.True(await storage.MarkOccurrenceEnqueuedAsync(
            occurrence.Id, claimed.ClaimToken!.Value, actionId, Now.AddMinutes(1)));
        await storage.MarkOccurrenceRetryingAsync(occurrence.Id, actionId, "transient", Now.AddMinutes(2));
        await storage.MarkOccurrenceRunningAsync(occurrence.Id, actionId, Now.AddMinutes(3));
        await storage.MarkOccurrenceCompletedAsync(occurrence.Id, Now.AddMinutes(4));

        var stored = await storage.FindOccurrenceAsync(occurrence.Id);
        Assert.Equal(MuleTaskOccurrenceStatus.Completed, stored!.Status);
        Assert.Equal(1, stored.MaterializationAttempts);
        Assert.Equal("transient", stored.LastError);
        Assert.False(await storage.ReleaseOccurrenceAsync(
            Ulid.NewUlid(), Ulid.NewUlid(), Now, "missing", Now));
        Assert.Equal(0, await storage.CleanOccurrencesAsync(Now.AddDays(-1), 0));
    }

    [Fact]
    public async Task AdvancingScheduleRequiresItsCurrentLease()
    {
        await using var scope = _provider.CreateAsyncScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        var schedule = await storage.UpsertScheduleAsync(CreateSchedule("advance"));
        var claimed = Assert.Single(await storage.ClaimDueSchedulesAsync(
            Now, "replica", 0, TimeSpan.FromMinutes(1)));

        Assert.False(await storage.AdvanceScheduleAsync(
            schedule.Id, Ulid.NewUlid(), Now.AddHours(1), 1, MuleScheduleStatus.Active, Now));
        Assert.False(await storage.AdvanceScheduleAsync(
            Ulid.NewUlid(), claimed.ClaimToken!.Value, Now.AddHours(1), 1, MuleScheduleStatus.Active, Now));
        Assert.True(await storage.AdvanceScheduleAsync(
            schedule.Id, claimed.ClaimToken!.Value, Now.AddHours(1), 2, MuleScheduleStatus.Active, Now));

        var stored = await storage.FindScheduleAsync(schedule.Name);
        Assert.Equal(2, stored!.Occurrences);
        Assert.Equal(Now.AddHours(1), stored.NextOccurrenceOnUtc);
        Assert.Null(stored.ClaimToken);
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
        await storage.MarkOccurrenceCompletedAsync(occurrence.Id, Now.AddSeconds(1));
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

        await storage.UpsertScheduleAsync(CreateSchedule("schedule-identity"));
        var scheduleConflict = CreateSchedule("schedule-identity");
        scheduleConflict.TaskKey = MuleTaskKey.From("tests.other.v1");
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await storage.UpsertScheduleAsync(scheduleConflict));
    }

    [Fact]
    public async Task ConcurrentScheduleInsertReturnsTheWinningSchedule()
    {
        await using var firstScope = _provider.CreateAsyncScope();
        await using var secondScope = _provider.CreateAsyncScope();
        var first = firstScope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        var second = secondScope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        _saveRace.Arm<MuleSchedule>(EntityState.Added);

        var losingWrite = first.UpsertScheduleAsync(CreateSchedule("schedule-insert-race")).AsTask();
        await _saveRace.WaitUntilSavingAsync();
        var winner = await second.UpsertScheduleAsync(CreateSchedule("schedule-insert-race"));
        _saveRace.Release();
        var recovered = await losingWrite;

        Assert.Equal(winner.Id, recovered.Id);
    }

    [Fact]
    public async Task ConcurrentScheduleInsertRejectsAConflictingTask()
    {
        await using var firstScope = _provider.CreateAsyncScope();
        await using var secondScope = _provider.CreateAsyncScope();
        var first = firstScope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        var second = secondScope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        var requested = CreateSchedule("schedule-conflict-race");
        var winning = CreateSchedule("schedule-conflict-race");
        winning.TaskKey = MuleTaskKey.From("tests.competing-task.v1");
        _saveRace.Arm<MuleSchedule>(EntityState.Added);

        var losingWrite = first.UpsertScheduleAsync(requested).AsTask();
        await _saveRace.WaitUntilSavingAsync();
        await second.UpsertScheduleAsync(winning);
        _saveRace.Release();

        await Assert.ThrowsAsync<InvalidOperationException>(() => losingWrite);
    }

    [Fact]
    public async Task ConcurrentOccurrenceInsertIsIdempotentAndProtectsTaskIdentity()
    {
        await using var firstScope = _provider.CreateAsyncScope();
        await using var secondScope = _provider.CreateAsyncScope();
        var first = firstScope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        var second = secondScope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        _saveRace.Arm<MuleTaskOccurrence>(EntityState.Added);

        var losingWrite = first.AddOccurrenceAsync(CreateOccurrence("occurrence-insert-race")).AsTask();
        await _saveRace.WaitUntilSavingAsync();
        var winner = await second.AddOccurrenceAsync(CreateOccurrence("occurrence-insert-race"));
        _saveRace.Release();
        Assert.Equal(winner.Id, (await losingWrite).Id);

        await using var thirdScope = _provider.CreateAsyncScope();
        await using var fourthScope = _provider.CreateAsyncScope();
        var third = thirdScope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        var fourth = fourthScope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        var requested = CreateOccurrence("occurrence-conflict-race");
        var winning = CreateOccurrence("occurrence-conflict-race");
        winning.TaskKey = MuleTaskKey.From("tests.competing-task.v1");
        _saveRace.Arm<MuleTaskOccurrence>(EntityState.Added);
        var conflictingWrite = third.AddOccurrenceAsync(requested).AsTask();
        await _saveRace.WaitUntilSavingAsync();
        await fourth.AddOccurrenceAsync(winning);
        _saveRace.Release();

        await Assert.ThrowsAsync<InvalidOperationException>(() => conflictingWrite);
    }

    [Fact]
    public async Task StateUpdatesReportOptimisticConcurrencyFailures()
    {
        MuleTaskName name = MuleTaskName.From("schedule-update-race");
        await using (var setup = _provider.CreateAsyncScope())
            await setup.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>()
                .UpsertScheduleAsync(CreateSchedule(name.Value));
        await using var firstScope = _provider.CreateAsyncScope();
        await using var secondScope = _provider.CreateAsyncScope();
        var first = firstScope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        var second = secondScope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        _saveRace.Arm<MuleSchedule>(EntityState.Modified);

        var losingUpdate = first.UpdateScheduleStateAsync(
            name, MuleScheduleStatus.Paused, null, Now.AddMinutes(1)).AsTask();
        await _saveRace.WaitUntilSavingAsync();
        await second.UpdateScheduleStateAsync(
            name, MuleScheduleStatus.Disabled, null, Now.AddMinutes(2));
        _saveRace.Release();

        await Assert.ThrowsAsync<DbUpdateConcurrencyException>(() => losingUpdate);
    }

    [Fact]
    public async Task OccurrenceUpdatesStopAfterTheConfiguredConcurrencyBudget()
    {
        await using var scope = _provider.CreateAsyncScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        var occurrence = await storage.AddOccurrenceAsync(CreateOccurrence("forced-concurrency"));
        _forcedConcurrency.Arm(5);

        await storage.MarkOccurrenceCompletedAsync(occurrence.Id, Now.AddMinutes(1));

        Assert.Equal(MuleTaskOccurrenceStatus.Pending, (await storage.FindOccurrenceAsync(occurrence.Id))!.Status);

        await storage.MarkOccurrenceCompletedAsync(Ulid.NewUlid(), Now);
    }

    [Fact]
    public async Task ClaimedMutationStopsAfterAConcurrencyConflict()
    {
        await using var scope = _provider.CreateAsyncScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        var occurrence = await storage.AddOccurrenceAsync(CreateOccurrence("claimed-conflict"));
        var claimed = Assert.Single(await storage.ClaimPendingOccurrencesAsync(
            Now, "replica", 1, TimeSpan.FromMinutes(1)));
        _forcedConcurrency.Arm(1);

        Assert.False(await storage.MarkOccurrenceEnqueuedAsync(
            occurrence.Id, claimed.ClaimToken!.Value, Ulid.NewUlid(), Now));
    }

    [Fact]
    public void ScheduleClaimRecheckRejectsChangedRows()
    {
        var schedule = CreateSchedule("eligibility");
        Assert.True(EntityFrameworkMuleSchedulingStorage<TestDbContext>.CanClaimSchedule(schedule, Now));
        Assert.False(EntityFrameworkMuleSchedulingStorage<TestDbContext>.CanClaimSchedule(null, Now));

        schedule.Status = MuleScheduleStatus.Paused;
        Assert.False(EntityFrameworkMuleSchedulingStorage<TestDbContext>.CanClaimSchedule(schedule, Now));
        schedule.Status = MuleScheduleStatus.Active;
        schedule.NextOccurrenceOnUtc = null;
        Assert.False(EntityFrameworkMuleSchedulingStorage<TestDbContext>.CanClaimSchedule(schedule, Now));
        schedule.NextOccurrenceOnUtc = Now.AddSeconds(1);
        Assert.False(EntityFrameworkMuleSchedulingStorage<TestDbContext>.CanClaimSchedule(schedule, Now));
        schedule.NextOccurrenceOnUtc = Now;
        schedule.ClaimToken = Ulid.NewUlid();
        schedule.ClaimExpiresOnUtc = null;
        Assert.False(EntityFrameworkMuleSchedulingStorage<TestDbContext>.CanClaimSchedule(schedule, Now));
        schedule.ClaimExpiresOnUtc = Now.AddSeconds(1);
        Assert.False(EntityFrameworkMuleSchedulingStorage<TestDbContext>.CanClaimSchedule(schedule, Now));
        schedule.ClaimExpiresOnUtc = Now;
        Assert.True(EntityFrameworkMuleSchedulingStorage<TestDbContext>.CanClaimSchedule(schedule, Now));
    }

    [Fact]
    public void OccurrenceClaimRecheckRejectsChangedRows()
    {
        var occurrence = CreateOccurrence("eligibility");
        Assert.True(EntityFrameworkMuleSchedulingStorage<TestDbContext>.CanClaimOccurrence(occurrence, Now));
        Assert.False(EntityFrameworkMuleSchedulingStorage<TestDbContext>.CanClaimOccurrence(null, Now));

        occurrence.NotBeforeUtc = Now.AddSeconds(1);
        Assert.False(EntityFrameworkMuleSchedulingStorage<TestDbContext>.CanClaimOccurrence(occurrence, Now));
        occurrence.NotBeforeUtc = Now;
        occurrence.Status = MuleTaskOccurrenceStatus.Completed;
        Assert.False(EntityFrameworkMuleSchedulingStorage<TestDbContext>.CanClaimOccurrence(occurrence, Now));
        occurrence.Status = MuleTaskOccurrenceStatus.Claimed;
        occurrence.ClaimExpiresOnUtc = null;
        Assert.False(EntityFrameworkMuleSchedulingStorage<TestDbContext>.CanClaimOccurrence(occurrence, Now));
        occurrence.ClaimExpiresOnUtc = Now.AddSeconds(1);
        Assert.False(EntityFrameworkMuleSchedulingStorage<TestDbContext>.CanClaimOccurrence(occurrence, Now));
        occurrence.ClaimExpiresOnUtc = Now;
        Assert.True(EntityFrameworkMuleSchedulingStorage<TestDbContext>.CanClaimOccurrence(occurrence, Now));
    }

    [Fact]
    public void ClaimTokenMatchingRequiresAPresentExactToken()
    {
        var token = Ulid.NewUlid();

        Assert.False(EntityFrameworkMuleSchedulingStorage<TestDbContext>.HasClaim(null, token));
        Assert.False(EntityFrameworkMuleSchedulingStorage<TestDbContext>.HasClaim(Ulid.NewUlid(), token));
        Assert.True(EntityFrameworkMuleSchedulingStorage<TestDbContext>.HasClaim(token, token));
    }

    private static MuleSchedule CreateSchedule(string name) => new()
    {
        Name = MuleTaskName.From(name),
        TaskKey = TestTask.Key,
        Tenant = TenantKey.From("tenant:north"),
        Resource = ResourceKey.From("scheduling"),
        Cron = "* * * * *",
        NextOccurrenceOnUtc = Now,
        CreatedOnUtc = Now,
        UpdatedOnUtc = Now
    };

    private static MuleTaskOccurrence CreateOccurrence(string name, DateTimeOffset? timestamp = null) => new()
    {
        Name = MuleTaskName.From(name),
        TaskKey = TestTask.Key,
        Tenant = TenantKey.From("tenant:north"),
        Resource = ResourceKey.From("scheduling"),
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

    private sealed class SaveRaceInterceptor : SaveChangesInterceptor
    {
        private TaskCompletionSource _entered = NewSignal();
        private TaskCompletionSource _release = NewSignal();
        private Type _entityType;
        private EntityState _state;
        private int _armed;

        public void Arm<TEntity>(EntityState state)
        {
            _entered = NewSignal();
            _release = NewSignal();
            _entityType = typeof(TEntity);
            _state = state;
            Volatile.Write(ref _armed, 1);
        }

        public Task WaitUntilSavingAsync() => _entered.Task.WaitAsync(TimeSpan.FromSeconds(10));

        public void Release() => _release.TrySetResult();

        public override async ValueTask<InterceptionResult<int>> SavingChangesAsync(
            DbContextEventData eventData,
            InterceptionResult<int> result,
            CancellationToken cancellationToken = default)
        {
            var matches = eventData.Context?.ChangeTracker.Entries()
                .Any(entry => entry.Entity.GetType() == _entityType && entry.State == _state) == true;
            if (!matches || Interlocked.Exchange(ref _armed, 0) == 0) return result;

            _entered.TrySetResult();
            await _release.Task.WaitAsync(cancellationToken);
            return result;
        }

        private static TaskCompletionSource NewSignal()
            => new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class ForcedConcurrencyInterceptor : SaveChangesInterceptor
    {
        private int _failuresRemaining;

        public void Arm(int failures) => Volatile.Write(ref _failuresRemaining, failures);

        public override ValueTask<InterceptionResult<int>> SavingChangesAsync(
            DbContextEventData eventData,
            InterceptionResult<int> result,
            CancellationToken cancellationToken = default)
        {
            if (Interlocked.Decrement(ref _failuresRemaining) >= 0
                && eventData.Context?.ChangeTracker.Entries<MuleTaskOccurrence>()
                    .Any(entry => entry.State == EntityState.Modified) == true)
                throw new DbUpdateConcurrencyException("Forced concurrency conflict.");
            return ValueTask.FromResult(result);
        }
    }
}
