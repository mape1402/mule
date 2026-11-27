namespace Mule.Scheduling.Testing.Tests;

using Microsoft.Extensions.DependencyInjection;
using Mule.Configuration;
using Mule.Scheduling;
using Mule.Scheduling.Testing;

public sealed class MuleSchedulingTestingTests
{
    private static readonly DateTimeOffset Start = new(2026, 11, 27, 18, 0, 0, TimeSpan.Zero);

    [Fact]
    public void ManualTimeProviderFiresOneShotAndPeriodicTimers()
    {
        var time = new MuleSchedulingManualTimeProvider(Start);
        var callbacks = 0;
        using var timer = time.CreateTimer(_ => callbacks++, null, TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(2));

        time.Advance(TimeSpan.FromSeconds(59));
        Assert.Equal(0, callbacks);
        time.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal(1, callbacks);
        time.Advance(TimeSpan.FromMinutes(2));
        Assert.Equal(2, callbacks);
        Assert.Throws<ArgumentOutOfRangeException>(() => time.Advance(TimeSpan.FromSeconds(-1)));
        Assert.Throws<ArgumentOutOfRangeException>(() => time.SetUtcNow(Start));
    }

    [Fact]
    public async Task ManualTimeProviderSupportsTimerLifecycleAndValidatesTimeouts()
    {
        var defaultTime = new MuleSchedulingManualTimeProvider();
        Assert.Equal(TimeSpan.TicksPerSecond, defaultTime.TimestampFrequency);
        Assert.Equal(defaultTime.GetUtcNow().UtcTicks, defaultTime.GetTimestamp());

        var time = new MuleSchedulingManualTimeProvider(Start);
        Assert.Throws<ArgumentNullException>(() => time.CreateTimer(
            null, null, TimeSpan.Zero, Timeout.InfiniteTimeSpan));
        Assert.Throws<ArgumentOutOfRangeException>(() => time.CreateTimer(
            _ => { }, null, TimeSpan.FromMilliseconds(-2), Timeout.InfiniteTimeSpan));
        Assert.Throws<ArgumentOutOfRangeException>(() => time.CreateTimer(
            _ => { }, null, TimeSpan.Zero, TimeSpan.FromMilliseconds(-2)));

        var callbacks = 0;
        var timer = time.CreateTimer(_ => callbacks++, null, TimeSpan.FromMinutes(1), Timeout.InfiniteTimeSpan);
        time.SetUtcNow(Start.AddMinutes(1));
        time.Advance(TimeSpan.FromMinutes(1));
        Assert.Equal(1, callbacks);
        await timer.DisposeAsync();
        Assert.False(timer.Change(TimeSpan.Zero, Timeout.InfiniteTimeSpan));

        using var disabled = time.CreateTimer(
            _ => callbacks++, null, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
        time.Advance(TimeSpan.FromDays(1));
        Assert.Equal(1, callbacks);
    }

    [Fact]
    public async Task HarnessAdvancesSchedulesAndExecutesTasksDeterministically()
    {
        var executions = new ExecutionSink();
        var services = new ServiceCollection();
        services.AddSingleton(executions);
        services.AddMule(mule => mule.UseScheduling(scheduling => scheduling
            .UseTesting(Start)
            .AddTask<TestTask>(MuleTaskName.From("testing.every-minute"), options => options.Cron = "* * * * *")));
        await using var provider = services.BuildServiceProvider();
        var harness = provider.GetRequiredService<IMuleSchedulingTestHarness>();

        Assert.Equal(Start, harness.Time.GetUtcNow());
        Assert.Equal(0, (await harness.RunDueAsync()).GeneratedOccurrences);
        var concurrent = await Task.WhenAll(Enumerable.Range(0, 20).Select(_ => harness.RunDueAsync()));
        Assert.All(concurrent, value => Assert.Equal(0, value.GeneratedOccurrences));
        var result = await harness.AdvanceAsync(TimeSpan.FromMinutes(1));

        Assert.Equal(1, result.GeneratedOccurrences);
        Assert.Equal(1, result.MaterializedActions);
        var schedule = await harness.FindScheduleAsync(MuleTaskName.From("testing.every-minute"));
        Assert.Equal(1, schedule!.Occurrences);
    }

    [Fact]
    public async Task ConcurrentFirstRunsInitializeDefaultSchedulesOnce()
    {
        using var entered = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var services = new ServiceCollection();
        services.AddSingleton(new ExecutionSink());
        services.AddMule(mule => mule.UseScheduling(scheduling => scheduling
            .UseTesting(Start)
            .AddTask<TestTask>(MuleTaskName.From("testing.blocked-initialization"), options =>
            {
                entered.Set();
                Assert.True(release.Wait(TimeSpan.FromSeconds(5)));
                options.Cron = "* * * * *";
            })));
        await using var provider = services.BuildServiceProvider();
        var harness = provider.GetRequiredService<IMuleSchedulingTestHarness>();

        var first = Task.Run(() => harness.RunDueAsync());
        Assert.True(entered.Wait(TimeSpan.FromSeconds(5)));
        var second = Task.Run(() => harness.RunDueAsync());
        await Task.Delay(25);
        release.Set();

        await Task.WhenAll(first, second);
        Assert.NotNull(await harness.FindScheduleAsync(MuleTaskName.From("testing.blocked-initialization")));
    }

    [Fact]
    public async Task WaitForOccurrenceReturnsStateAndTimesOutPrecisely()
    {
        var services = new ServiceCollection();
        services.AddSingleton(new ExecutionSink());
        services.AddMule(mule => mule.UseScheduling(scheduling => scheduling
            .UseTesting(Start)
            .AddTask<TestTask>()));
        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var scheduler = scope.ServiceProvider.GetRequiredService<IMuleTaskScheduler>();
        var receipt = await scheduler.EnqueueAsync<TestTask>(MuleTaskName.From("testing.once"), new MuleTaskEnqueueOptions());
        var harness = provider.GetRequiredService<IMuleSchedulingTestHarness>();

        await harness.RunDueAsync();
        Assert.Equal(receipt.OccurrenceId, (await harness.FindOccurrenceAsync(receipt.OccurrenceId))!.Id);
        var enqueued = await harness.WaitForOccurrenceAsync(receipt.OccurrenceId, MuleTaskOccurrenceStatus.Enqueued);
        Assert.Equal(receipt.OccurrenceId, enqueued.Id);
        await Assert.ThrowsAsync<TimeoutException>(() => harness.WaitForOccurrenceAsync(
            Ulid.NewUlid(), MuleTaskOccurrenceStatus.Completed, TimeSpan.FromMilliseconds(30)));
        await Assert.ThrowsAsync<TimeoutException>(() => harness.WaitForOccurrenceAsync(
            Ulid.NewUlid(), MuleTaskOccurrenceStatus.Completed, TimeSpan.FromMilliseconds(5)));
        await Assert.ThrowsAsync<TimeoutException>(() => harness.WaitForOccurrenceAsync(
            Ulid.NewUlid(), MuleTaskOccurrenceStatus.Completed, TimeSpan.FromMilliseconds(15)));
        using var cancelled = new CancellationTokenSource(TimeSpan.FromMilliseconds(15));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => harness.WaitForOccurrenceAsync(
            Ulid.NewUlid(), MuleTaskOccurrenceStatus.Completed, TimeSpan.FromSeconds(5), cancelled.Token));
    }

    [Fact]
    public void TestingRegistrationSupportsTheSystemClockAndValidatesBuilder()
    {
        Assert.Throws<ArgumentNullException>(() =>
            MuleSchedulingTestingRegistrationExtensions.UseTesting(null));

        var services = new ServiceCollection();
        services.AddMule(mule => mule.UseScheduling(scheduling => scheduling.UseTesting()));
        using var provider = services.BuildServiceProvider();
        Assert.InRange(
            provider.GetRequiredService<MuleSchedulingManualTimeProvider>().GetUtcNow(),
            DateTimeOffset.UtcNow.AddMinutes(-1),
            DateTimeOffset.UtcNow.AddMinutes(1));
    }

    [Fact]
    public void HarnessRequiresAllCollaborators()
    {
        var services = new ServiceCollection();
        services.AddMule(mule => mule.UseScheduling(scheduling => scheduling.UseTesting(Start)));
        using var provider = services.BuildServiceProvider();
        var time = provider.GetRequiredService<MuleSchedulingManualTimeProvider>();
        var coordinator = provider.GetRequiredService<MuleSchedulingCoordinator>();
        var storage = provider.GetRequiredService<IMuleSchedulingStorage>();

        Assert.Throws<ArgumentNullException>(() => new MuleSchedulingTestHarness(null, coordinator, storage));
        Assert.Throws<ArgumentNullException>(() => new MuleSchedulingTestHarness(time, null, storage));
        Assert.Throws<ArgumentNullException>(() => new MuleSchedulingTestHarness(time, coordinator, null));
    }

    private sealed class TestTask(ExecutionSink sink) : IMuleTask
    {
        public static MuleTaskKey Key => MuleTaskKey.From("tests.scheduling-harness.v1");
        public ValueTask ExecuteAsync(MuleTaskContext context, CancellationToken cancellationToken)
        {
            sink.Count++;
            return ValueTask.CompletedTask;
        }
    }

    private sealed class ExecutionSink
    {
        public int Count { get; set; }
    }
}
