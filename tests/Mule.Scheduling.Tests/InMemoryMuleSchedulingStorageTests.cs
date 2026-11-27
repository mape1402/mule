namespace Mule.Scheduling.Tests;

using Mule.Scheduling;

public sealed class InMemoryMuleSchedulingStorageTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 27, 18, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task CompetingReplicasClaimEachScheduleOnlyOnceUntilLeaseExpires()
    {
        var storage = new InMemoryMuleSchedulingStorage();
        var schedule = await storage.UpsertScheduleAsync(CreateSchedule("hourly"));

        var first = await storage.ClaimDueSchedulesAsync(Now, "replica-a", 10, TimeSpan.FromMinutes(2));
        var competing = await storage.ClaimDueSchedulesAsync(Now, "replica-b", 10, TimeSpan.FromMinutes(2));
        var recovered = await storage.ClaimDueSchedulesAsync(Now.AddMinutes(3), "replica-b", 10, TimeSpan.FromMinutes(2));

        Assert.Equal(schedule.Id, Assert.Single(first).Id);
        Assert.Empty(competing);
        Assert.Equal(schedule.Id, Assert.Single(recovered).Id);
        Assert.NotEqual(first.Single().ClaimToken, recovered.Single().ClaimToken);
    }

    [Fact]
    public async Task ScheduleAdvanceRequiresCurrentClaimAndUpdatesState()
    {
        var storage = new InMemoryMuleSchedulingStorage();
        var schedule = await storage.UpsertScheduleAsync(CreateSchedule("daily"));
        var claimed = Assert.Single(await storage.ClaimDueSchedulesAsync(Now, "replica", 1, TimeSpan.FromMinutes(1)));

        Assert.False(await storage.AdvanceScheduleAsync(schedule.Id, Ulid.NewUlid(), Now.AddDays(1), 1, MuleScheduleStatus.Active, Now));
        Assert.True(await storage.AdvanceScheduleAsync(schedule.Id, claimed.ClaimToken!.Value, Now.AddDays(1), 1, MuleScheduleStatus.Active, Now));
        Assert.Equal(Now.AddDays(1), await storage.GetNextScheduleOnUtcAsync(Now));
    }

    [Fact]
    public async Task OccurrenceClaimReleaseAndEnqueueAreProtectedByLeaseToken()
    {
        var storage = new InMemoryMuleSchedulingStorage();
        var occurrence = await storage.AddOccurrenceAsync(CreateOccurrence("one-time"));
        var claimed = Assert.Single(await storage.ClaimPendingOccurrencesAsync(Now, "replica", 10, TimeSpan.FromMinutes(1)));

        Assert.Empty(await storage.ClaimPendingOccurrencesAsync(Now, "other", 10, TimeSpan.FromMinutes(1)));
        Assert.False(await storage.MarkOccurrenceEnqueuedAsync(occurrence.Id, Ulid.NewUlid(), Ulid.NewUlid(), Now));
        Assert.True(await storage.ReleaseOccurrenceAsync(occurrence.Id, claimed.ClaimToken!.Value, Now.AddMinutes(5), "temporary", Now));
        Assert.Empty(await storage.ClaimPendingOccurrencesAsync(Now, "other", 10, TimeSpan.FromMinutes(1)));

        var retried = Assert.Single(await storage.ClaimPendingOccurrencesAsync(Now.AddMinutes(5), "other", 10, TimeSpan.FromMinutes(1)));
        var actionId = Ulid.NewUlid();
        Assert.True(await storage.MarkOccurrenceEnqueuedAsync(occurrence.Id, retried.ClaimToken!.Value, actionId, Now.AddMinutes(5)));
        var stored = await storage.FindOccurrenceAsync(occurrence.Id);
        Assert.Equal(actionId, stored.ActionId);
        Assert.Equal(1, stored.MaterializationAttempts);
        Assert.Equal("temporary", stored.LastError);
    }

    [Fact]
    public async Task LifecycleCleanupOnlyDeletesTerminalOldOccurrences()
    {
        var storage = new InMemoryMuleSchedulingStorage();
        var completed = await storage.AddOccurrenceAsync(CreateOccurrence("completed", Now.AddDays(-10)));
        var failed = await storage.AddOccurrenceAsync(CreateOccurrence("failed", Now.AddDays(-10)));
        var active = await storage.AddOccurrenceAsync(CreateOccurrence("active", Now.AddDays(-10)));
        await storage.MarkOccurrenceCompletedAsync(completed.Id, Now.AddDays(-9));
        await storage.MarkOccurrenceFailedAsync(failed.Id, "failure", Now.AddDays(-9));

        Assert.True(await storage.HasActiveOccurrenceAsync(active.ScheduleId!.Value));
        Assert.Equal(2, await storage.CleanOccurrencesAsync(Now.AddDays(-1), 10));
        Assert.Null(await storage.FindOccurrenceAsync(completed.Id));
        Assert.Null(await storage.FindOccurrenceAsync(failed.Id));
        Assert.NotNull(await storage.FindOccurrenceAsync(active.Id));
    }

    [Fact]
    public async Task QueueOverlapClaimsOnlyTheOldestOccurrenceUntilItCompletes()
    {
        var storage = new InMemoryMuleSchedulingStorage();
        var scheduleId = Ulid.NewUlid();
        var first = CreateOccurrence("queue-first");
        first.ScheduleId = scheduleId;
        first.Overlap = MuleOverlapPolicy.Queue;
        var second = CreateOccurrence("queue-second");
        second.ScheduleId = scheduleId;
        second.Overlap = MuleOverlapPolicy.Queue;
        second.ScheduledOnUtc = first.ScheduledOnUtc.AddSeconds(1);
        await storage.AddOccurrenceAsync(first);
        await storage.AddOccurrenceAsync(second);

        var claimed = Assert.Single(await storage.ClaimPendingOccurrencesAsync(Now.AddMinutes(1), "replica", 10, TimeSpan.FromMinutes(1)));
        var actionId = Ulid.NewUlid();
        await storage.MarkOccurrenceEnqueuedAsync(claimed.Id, claimed.ClaimToken!.Value, actionId, Now);
        Assert.Empty(await storage.ClaimPendingOccurrencesAsync(Now.AddMinutes(1), "replica", 10, TimeSpan.FromMinutes(1)));

        await storage.MarkOccurrenceCompletedAsync(first.Id, Now.AddMinutes(1));
        Assert.Equal(second.Id, Assert.Single(await storage.ClaimPendingOccurrencesAsync(
            Now.AddMinutes(1), "replica", 10, TimeSpan.FromMinutes(1))).Id);
    }

    [Fact]
    public async Task CompletionWinsTheMaterializationRace()
    {
        var storage = new InMemoryMuleSchedulingStorage();
        var occurrence = await storage.AddOccurrenceAsync(CreateOccurrence("fast-task"));
        var claimed = Assert.Single(await storage.ClaimPendingOccurrencesAsync(Now, "replica", 1, TimeSpan.FromMinutes(1)));
        var actionId = Ulid.NewUlid();

        await storage.MarkOccurrenceRunningAsync(occurrence.Id, actionId, Now);
        await storage.MarkOccurrenceCompletedAsync(occurrence.Id, Now);
        Assert.True(await storage.MarkOccurrenceEnqueuedAsync(
            occurrence.Id, claimed.ClaimToken!.Value, actionId, Now));

        var stored = await storage.FindOccurrenceAsync(occurrence.Id);
        Assert.Equal(MuleTaskOccurrenceStatus.Completed, stored.Status);
        Assert.Equal(actionId, stored.ActionId);
    }

    [Fact]
    public async Task TerminalOccurrenceCannotRegressToAnActiveState()
    {
        var storage = new InMemoryMuleSchedulingStorage();
        var occurrence = await storage.AddOccurrenceAsync(CreateOccurrence("terminal"));
        var actionId = Ulid.NewUlid();
        await storage.MarkOccurrenceCompletedAsync(occurrence.Id, Now);

        await storage.MarkOccurrenceRunningAsync(occurrence.Id, actionId, Now.AddMinutes(1));
        await storage.MarkOccurrenceRetryingAsync(occurrence.Id, actionId, "late retry", Now.AddMinutes(1));
        await storage.MarkOccurrenceFailedAsync(occurrence.Id, "late failure", Now.AddMinutes(1));

        var stored = await storage.FindOccurrenceAsync(occurrence.Id);
        Assert.Equal(MuleTaskOccurrenceStatus.Completed, stored.Status);
        Assert.Equal(Now, stored.CompletedOnUtc);
        Assert.Null(stored.LastError);
    }

    [Fact]
    public async Task NamesAreIdempotentButCannotChangeTaskIdentity()
    {
        var storage = new InMemoryMuleSchedulingStorage();
        var occurrence = CreateOccurrence("same-name");
        var stored = await storage.AddOccurrenceAsync(occurrence);

        Assert.Equal(stored.Id, (await storage.AddOccurrenceAsync(CreateOccurrence("same-name"))).Id);
        var conflict = CreateOccurrence("same-name");
        conflict.TaskKey = MuleTaskKey.From("other.v1");
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await storage.AddOccurrenceAsync(conflict));

        await storage.UpsertScheduleAsync(CreateSchedule("same-schedule"));
        var scheduleConflict = CreateSchedule("same-schedule");
        scheduleConflict.TaskKey = MuleTaskKey.From("other.v1");
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await storage.UpsertScheduleAsync(scheduleConflict));
    }

    [Fact]
    public async Task EmptyStorageHasNoNextDueScheduleAndHonorsCancellation()
    {
        var storage = new InMemoryMuleSchedulingStorage();
        Assert.Null(await storage.GetNextScheduleOnUtcAsync(Now));
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        await Assert.ThrowsAsync<OperationCanceledException>(async () =>
            await storage.ClaimPendingOccurrencesAsync(Now, "replica", 1, TimeSpan.FromMinutes(1), cancelled.Token));
    }

    private static MuleSchedule CreateSchedule(string name) => new()
    {
        Name = MuleTaskName.From(name),
        TaskKey = MuleTaskKey.From("tests.task.v1"),
        Cron = "* * * * *",
        NextOccurrenceOnUtc = Now,
        CreatedOnUtc = Now,
        UpdatedOnUtc = Now
    };

    private static MuleTaskOccurrence CreateOccurrence(string name, DateTimeOffset? updated = null) => new()
    {
        ScheduleId = Ulid.NewUlid(),
        Name = MuleTaskName.From(name),
        TaskKey = MuleTaskKey.From("tests.task.v1"),
        ScheduledOnUtc = updated ?? Now,
        NotBeforeUtc = updated ?? Now,
        CreatedOnUtc = updated ?? Now,
        UpdatedOnUtc = updated ?? Now
    };
}
