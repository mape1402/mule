namespace Mule.Scheduling.Tests;

using Microsoft.Extensions.DependencyInjection;
using Mule.Configuration;
using Mule.Scheduling;

public sealed class MuleScheduleManagerTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 27, 20, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task PauseAndResumePersistStateAndNotifyObservers()
    {
        var observer = new RecordingObserver();
        await using var provider = BuildProvider(observer);
        await using var scope = provider.CreateAsyncScope();
        var scheduler = scope.ServiceProvider.GetRequiredService<IMuleTaskScheduler>();
        var manager = scope.ServiceProvider.GetRequiredService<IMuleScheduleManager>();
        var name = MuleTaskName.From("cleanup.nightly");
        await scheduler.ScheduleAsync<CleanupTask>(name, new MuleTaskScheduleOptions { Cron = "0 0 * * *" });

        var paused = await manager.PauseAsync(name);
        var resumed = await manager.ResumeAsync(name);

        Assert.Equal(MuleScheduleStatus.Paused, paused.Status);
        Assert.Null(paused.NextOccurrenceOnUtc);
        Assert.Equal(MuleScheduleStatus.Active, resumed.Status);
        Assert.True(resumed.NextOccurrenceOnUtc > Now);
        Assert.Contains(observer.Events, x => x.Schedule?.Status == MuleScheduleStatus.Paused);
        Assert.Contains(observer.Events, x => x.Schedule?.Status == MuleScheduleStatus.Active);
    }

    [Fact]
    public async Task TriggerCreatesImmediatelyDueManualOccurrence()
    {
        var observer = new RecordingObserver();
        await using var provider = BuildProvider(observer);
        await using var scope = provider.CreateAsyncScope();
        var scheduler = scope.ServiceProvider.GetRequiredService<IMuleTaskScheduler>();
        var manager = scope.ServiceProvider.GetRequiredService<IMuleScheduleManager>();
        var storage = provider.GetRequiredService<IMuleSchedulingStorage>();
        var name = MuleTaskName.From("cleanup.hourly");
        await scheduler.ScheduleAsync<CleanupTask>(name, new MuleTaskScheduleOptions { Cron = "0 * * * *" });

        var receipt = await manager.TriggerAsync(name);
        var occurrence = await storage.FindOccurrenceAsync(receipt.OccurrenceId);

        Assert.Equal(MuleTaskOccurrenceSource.Manual, occurrence.Source);
        Assert.Equal(Now, occurrence.NotBeforeUtc);
        Assert.StartsWith("cleanup.hourly:manual:", occurrence.Name.Value, StringComparison.Ordinal);
        Assert.Contains(observer.Events, x => x.Occurrence?.Id == receipt.OccurrenceId);
    }

    [Fact]
    public async Task DeleteIsIdempotentAndRejectsActiveOccurrences()
    {
        var observer = new RecordingObserver();
        await using var provider = BuildProvider(observer);
        await using var scope = provider.CreateAsyncScope();
        var scheduler = scope.ServiceProvider.GetRequiredService<IMuleTaskScheduler>();
        var manager = scope.ServiceProvider.GetRequiredService<IMuleScheduleManager>();
        var active = MuleTaskName.From("cleanup.active");
        await scheduler.ScheduleAsync<CleanupTask>(active, new MuleTaskScheduleOptions { Cron = "0 * * * *" });
        await manager.TriggerAsync(active);

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await manager.DeleteAsync(active));

        var removable = MuleTaskName.From("cleanup.removable");
        await scheduler.ScheduleAsync<CleanupTask>(removable, new MuleTaskScheduleOptions { Cron = "0 * * * *" });
        Assert.True(await manager.DeleteAsync(removable));
        Assert.False(await manager.DeleteAsync(removable));
        Assert.Contains(observer.Events, x => x.Kind == MuleSchedulingEventKind.ScheduleDeleted && x.ScheduleName == removable);
    }

    [Fact]
    public async Task MissingSchedulesFailWithAStableError()
    {
        await using var provider = BuildProvider(new RecordingObserver());
        await using var scope = provider.CreateAsyncScope();
        var manager = scope.ServiceProvider.GetRequiredService<IMuleScheduleManager>();
        var missing = MuleTaskName.From("missing.schedule");

        var pause = await Assert.ThrowsAsync<InvalidOperationException>(async () => await manager.PauseAsync(missing));
        var resume = await Assert.ThrowsAsync<InvalidOperationException>(async () => await manager.ResumeAsync(missing));
        var trigger = await Assert.ThrowsAsync<InvalidOperationException>(async () => await manager.TriggerAsync(missing));

        Assert.Contains("was not found", pause.Message, StringComparison.Ordinal);
        Assert.Contains("was not found", resume.Message, StringComparison.Ordinal);
        Assert.Contains("was not found", trigger.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ResumeRejectsAScheduleWithoutFutureOccurrences()
    {
        await using var provider = BuildProvider(new RecordingObserver());
        var storage = provider.GetRequiredService<IMuleSchedulingStorage>();
        var name = MuleTaskName.From("cleanup.expired");
        await storage.UpsertScheduleAsync(new MuleSchedule
        {
            Name = name,
            TaskKey = CleanupTask.Key,
            Cron = "0 * * * *",
            EndsOnUtc = Now.AddMinutes(-1),
            Status = MuleScheduleStatus.Paused,
            CreatedOnUtc = Now.AddDays(-1),
            UpdatedOnUtc = Now.AddDays(-1)
        });

        await using var scope = provider.CreateAsyncScope();
        var error = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await scope.ServiceProvider.GetRequiredService<IMuleScheduleManager>().ResumeAsync(name));

        Assert.Contains("no future occurrence", error.Message, StringComparison.Ordinal);
    }

    private static ServiceProvider BuildProvider(IMuleSchedulingObserver observer)
    {
        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(new FixedTimeProvider());
        services.AddSingleton(observer);
        services.AddSingleton<IMuleSchedulingObserver>(observer);
        services.AddMule(mule => mule.UseScheduling(scheduling => scheduling.AddTask<CleanupTask>()));
        return services.BuildServiceProvider();
    }

    private sealed class FixedTimeProvider : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => Now;
    }

    private sealed class RecordingObserver : IMuleSchedulingObserver
    {
        public List<MuleSchedulingEvent> Events { get; } = [];

        public ValueTask OnEventAsync(MuleSchedulingEvent schedulingEvent, CancellationToken cancellationToken = default)
        {
            Events.Add(schedulingEvent);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class CleanupTask : IMuleTask
    {
        public static MuleTaskKey Key => MuleTaskKey.From("tests.manager-cleanup.v1");
        public ValueTask ExecuteAsync(MuleTaskContext context, CancellationToken cancellationToken) => ValueTask.CompletedTask;
    }
}
