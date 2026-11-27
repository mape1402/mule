namespace Mule.Scheduling.Tests;

using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Mule.Configuration;
using Mule.Scheduling;

public sealed class MuleTaskSchedulerTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 27, 18, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task EnqueuePersistsTypedRequestAndConfiguredExecutionOptions()
    {
        await using var provider = BuildProvider();
        await using var scope = provider.CreateAsyncScope();
        var scheduler = scope.ServiceProvider.GetRequiredService<IMuleTaskScheduler>();
        var storage = provider.GetRequiredService<IMuleSchedulingStorage>();
        var request = new ReportRequest(Guid.NewGuid(), 100);

        var receipt = await scheduler.EnqueueAsync<ReportTask, ReportRequest>(
            MuleTaskName.From("reports.tenant-100"),
            request,
            options =>
            {
                options.ExecuteOnUtc = Now.AddMinutes(5);
                options.Lane = "reports";
                options.CorrelationId = "trace-100";
                options.RequestVersion = 2;
                options.Metadata["tenant"] = "100";
            });

        var occurrence = await storage.FindOccurrenceAsync(receipt.OccurrenceId);
        Assert.NotNull(occurrence);
        Assert.Equal(ReportTask.Key, occurrence.TaskKey);
        Assert.Equal("reports", occurrence.Lane);
        Assert.Equal("trace-100", occurrence.CorrelationId);
        Assert.Equal(2, occurrence.RequestVersion);
        Assert.Equal(TenantKey.From("tenant:north"), occurrence.Tenant);
        Assert.Equal(ResourceKey.From("reports"), occurrence.Resource);
        Assert.Equal(Now.AddMinutes(5), occurrence.NotBeforeUtc);
        Assert.Equal(request, JsonSerializer.Deserialize<ReportRequest>(occurrence.Request, new JsonSerializerOptions(JsonSerializerDefaults.Web)));
        Assert.Equal("100", JsonDocument.Parse(occurrence.Metadata).RootElement.GetProperty("tenant").GetString());
    }

    [Fact]
    public async Task EnqueueWithoutRequestUsesNowAndIsIdempotentByName()
    {
        await using var provider = BuildProvider();
        await using var scope = provider.CreateAsyncScope();
        var scheduler = scope.ServiceProvider.GetRequiredService<IMuleTaskScheduler>();
        var name = MuleTaskName.From("cleanup.once");

        var first = await scheduler.EnqueueAsync<CleanupTask>(name, new MuleTaskEnqueueOptions());
        var duplicate = await scheduler.EnqueueAsync<CleanupTask>(name, new MuleTaskEnqueueOptions());

        Assert.Equal(first.OccurrenceId, duplicate.OccurrenceId);
        var occurrence = await provider.GetRequiredService<IMuleSchedulingStorage>().FindOccurrenceAsync(first.OccurrenceId);
        Assert.Equal(Now, occurrence.ScheduledOnUtc);
        Assert.Null(occurrence.Request);
    }

    [Fact]
    public async Task ScheduleUpsertsDefinitionAndPersistsRequestSnapshot()
    {
        await using var provider = BuildProvider();
        await using var scope = provider.CreateAsyncScope();
        var scheduler = scope.ServiceProvider.GetRequiredService<IMuleTaskScheduler>();
        var name = MuleTaskName.From("reports.nightly");
        var request = new ReportRequest(Guid.NewGuid(), 200);

        var first = await scheduler.ScheduleAsync<ReportTask, ReportRequest>(name, request, options =>
        {
            options.Cron = "0 2 * * *";
            options.Lane = "nightly";
        });
        var updated = await scheduler.ScheduleAsync<ReportTask, ReportRequest>(name, request, new MuleTaskScheduleOptions
        {
            Cron = "0 3 * * *",
            Lane = "nightly"
        });

        var schedule = await provider.GetRequiredService<IMuleSchedulingStorage>().FindScheduleAsync(name);
        Assert.Equal(first.ScheduleId, updated.ScheduleId);
        Assert.Equal(2, updated.Revision);
        Assert.Equal("0 3 * * *", schedule.Cron);
        Assert.Equal(MuleScheduleSource.Runtime, schedule.Source);
        Assert.Equal(TenantKey.From("tenant:north"), schedule.Tenant);
        Assert.Equal(ResourceKey.From("reports"), schedule.Resource);
        Assert.Contains(request.TenantId.ToString(), schedule.Request);
        Assert.True(schedule.NextOccurrenceOnUtc > Now);
    }

    [Fact]
    public async Task DisabledAndExhaustedSchedulesDoNotReceiveANextOccurrence()
    {
        await using var provider = BuildProvider();
        await using var scope = provider.CreateAsyncScope();
        var scheduler = scope.ServiceProvider.GetRequiredService<IMuleTaskScheduler>();

        await scheduler.ScheduleAsync<CleanupTask>(MuleTaskName.From("cleanup.disabled"), new MuleTaskScheduleOptions
        {
            Cron = "0 0 * * *",
            Enabled = false
        });

        var stored = await provider.GetRequiredService<IMuleSchedulingStorage>()
            .FindScheduleAsync(MuleTaskName.From("cleanup.disabled"));
        Assert.Equal(MuleScheduleStatus.Disabled, stored.Status);
        Assert.Null(stored.NextOccurrenceOnUtc);

        var exhaustedName = MuleTaskName.From("cleanup.exhausted");
        await provider.GetRequiredService<IMuleSchedulingStorage>().UpsertScheduleAsync(new MuleSchedule
        {
            Name = exhaustedName,
            TaskKey = CleanupTask.Key,
            Cron = "0 0 * * *",
            MaxOccurrences = 1,
            Occurrences = 1,
            Status = MuleScheduleStatus.Active,
            NextOccurrenceOnUtc = Now,
            CreatedOnUtc = Now,
            UpdatedOnUtc = Now
        });
        await scheduler.ScheduleAsync<CleanupTask>(exhaustedName, options =>
        {
            options.Cron = "0 0 * * *";
            options.MaxOccurrences = 1;
        });
        var exhausted = await provider.GetRequiredService<IMuleSchedulingStorage>().FindScheduleAsync(exhaustedName);
        Assert.Equal(MuleScheduleStatus.Completed, exhausted!.Status);
        Assert.Null(exhausted.NextOccurrenceOnUtc);
    }

    [Fact]
    public async Task NonRequestConfigureOverloadsCreateWork()
    {
        await using var provider = BuildProvider();
        await using var scope = provider.CreateAsyncScope();
        var scheduler = scope.ServiceProvider.GetRequiredService<IMuleTaskScheduler>();

        var enqueued = await scheduler.EnqueueAsync<CleanupTask>(
            MuleTaskName.From("cleanup.configure"), options => options.Lane = "maintenance");
        var scheduled = await scheduler.ScheduleAsync<CleanupTask>(
            MuleTaskName.From("cleanup.schedule.configure"), options => options.Cron = "0 1 * * *");

        Assert.NotEqual(Ulid.Empty, enqueued.OccurrenceId);
        Assert.NotEqual(Ulid.Empty, scheduled.ScheduleId);
    }

    [Fact]
    public async Task SchedulerRejectsInvalidOptionsAndUnregisteredTasks()
    {
        await using var provider = BuildProvider();
        await using var scope = provider.CreateAsyncScope();
        var scheduler = scope.ServiceProvider.GetRequiredService<IMuleTaskScheduler>();

        await Assert.ThrowsAsync<ArgumentException>(async () => await scheduler.EnqueueAsync<CleanupTask>(
            MuleTaskName.From("cleanup.invalid"),
            new MuleTaskEnqueueOptions { Lane = "" }));
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await scheduler.EnqueueAsync<UnregisteredTask>(
            MuleTaskName.From("missing.task"),
            new MuleTaskEnqueueOptions()));
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await scheduler.EnqueueAsync<ReportTask, ReportRequest>(
            MuleTaskName.From("reports.null"),
            null,
            new MuleTaskEnqueueOptions()));
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await scheduler.ScheduleAsync<ReportTask, ReportRequest>(
            MuleTaskName.From("reports.schedule-null"),
            null,
            new MuleTaskScheduleOptions { Cron = "0 0 * * *" }));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () => await scheduler.EnqueueAsync<CleanupTask>(
            MuleTaskName.From("cleanup.version"),
            new MuleTaskEnqueueOptions { RequestVersion = 0 }));
        Assert.Throws<ArgumentNullException>(() => scheduler.EnqueueAsync<CleanupTask>(
            MuleTaskName.From("cleanup.null-configure"), (Action<MuleTaskEnqueueOptions>)null));
        Assert.Throws<ArgumentNullException>(() => scheduler.ScheduleAsync<CleanupTask>(
            MuleTaskName.From("cleanup.null-schedule-configure"), (Action<MuleTaskScheduleOptions>)null));

        var concrete = Assert.IsType<MuleTaskScheduler>(scheduler);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await concrete.ScheduleCoreAsync(
            typeof(CleanupTask),
            MuleTaskKey.From("tests.wrong-key.v1"),
            MuleTaskName.From("cleanup.wrong-key"),
            null,
            new MuleTaskScheduleOptions { Cron = "0 0 * * *" },
            MuleScheduleSource.Runtime,
            default));
    }

    private static ServiceProvider BuildProvider()
    {
        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(new FixedTimeProvider(Now));
        services.AddSingleton<IMuleTaskOptionsFilter, RecordingTaskOptionsFilter>();
        services.AddMule(mule => mule.UseScheduling(scheduling => scheduling
            .AddTask<CleanupTask>()
            .AddTask<ReportTask, ReportRequest>()));
        return services.BuildServiceProvider();
    }

    private sealed class FixedTimeProvider(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }

    private sealed class RecordingTaskOptionsFilter : IMuleTaskOptionsFilter
    {
        public ValueTask ApplyAsync(MuleTaskEnqueueFilterContext context, CancellationToken cancellationToken)
        {
            context.Options.Tenant ??= TenantKey.From("tenant:north");
            context.Options.Resource ??= ResourceKey.From("reports");
            return ValueTask.CompletedTask;
        }

        public ValueTask ApplyAsync(MuleTaskScheduleFilterContext context, CancellationToken cancellationToken)
        {
            context.Options.Tenant ??= TenantKey.From("tenant:north");
            context.Options.Resource ??= ResourceKey.From("reports");
            return ValueTask.CompletedTask;
        }
    }

    private sealed class CleanupTask : IMuleTask
    {
        public static MuleTaskKey Key => MuleTaskKey.From("tests.scheduler-cleanup.v1");
        public ValueTask ExecuteAsync(MuleTaskContext context, CancellationToken cancellationToken) => ValueTask.CompletedTask;
    }

    private sealed class ReportTask : IMuleTask<ReportRequest>
    {
        public static MuleTaskKey Key => MuleTaskKey.From("tests.report.v1");
        public ValueTask ExecuteAsync(MuleTaskContext<ReportRequest> context, CancellationToken cancellationToken) => ValueTask.CompletedTask;
    }

    private sealed class UnregisteredTask : IMuleTask
    {
        public static MuleTaskKey Key => MuleTaskKey.From("tests.missing.v1");
        public ValueTask ExecuteAsync(MuleTaskContext context, CancellationToken cancellationToken) => ValueTask.CompletedTask;
    }

    private sealed record ReportRequest(Guid TenantId, int AccountId);
}
