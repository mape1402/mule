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
        var result = await harness.AdvanceAsync(TimeSpan.FromMinutes(1));

        Assert.Equal(1, result.GeneratedOccurrences);
        Assert.Equal(1, result.MaterializedActions);
        var schedule = await harness.FindScheduleAsync(MuleTaskName.From("testing.every-minute"));
        Assert.Equal(1, schedule!.Occurrences);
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
        var enqueued = await harness.WaitForOccurrenceAsync(receipt.OccurrenceId, MuleTaskOccurrenceStatus.Enqueued);
        Assert.Equal(receipt.OccurrenceId, enqueued.Id);
        await Assert.ThrowsAsync<TimeoutException>(() => harness.WaitForOccurrenceAsync(
            Ulid.NewUlid(), MuleTaskOccurrenceStatus.Completed, TimeSpan.FromMilliseconds(30)));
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
