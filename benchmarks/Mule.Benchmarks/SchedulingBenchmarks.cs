namespace Mule.Benchmarks;

using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Mule.Configuration;
using Mule.Scheduling;

[MemoryDiagnoser]
[InvocationCount(16)]
public class SchedulingBenchmarks
{
    private const int Operations = 100;
    private ServiceProvider _provider = null!;
    private IMuleTaskScheduler _scheduler = null!;
    private int _sequence;

    [GlobalSetup]
    public void Setup()
    {
        var services = new ServiceCollection();
        services.AddMule(mule => mule
            .UseInMemory()
            .UseScheduling(scheduling => scheduling.AddTask<BenchmarkTask, BenchmarkRequest>()));
        _provider = services.BuildServiceProvider();
        _scheduler = _provider.GetRequiredService<IMuleTaskScheduler>();
    }

    [Benchmark(OperationsPerInvoke = Operations)]
    public async Task EnqueueOneHundred()
    {
        var start = Interlocked.Add(ref _sequence, Operations);
        for (var index = 0; index < Operations; index++)
        {
            var value = start + index;
            await _scheduler.EnqueueAsync<BenchmarkTask, BenchmarkRequest>(
                MuleTaskName.From($"benchmark.enqueue.{value}"),
                new BenchmarkRequest(value),
                options => options.CorrelationId = $"benchmark-{value}");
        }
    }

    [Benchmark(OperationsPerInvoke = Operations)]
    public async Task UpsertOneHundredSchedules()
    {
        for (var index = 0; index < Operations; index++)
        {
            await _scheduler.ScheduleAsync<BenchmarkTask, BenchmarkRequest>(
                MuleTaskName.From($"benchmark.schedule.{index}"),
                new BenchmarkRequest(index),
                options =>
                {
                    options.Cron = "0 * * * *";
                    options.Lane = "benchmarks";
                });
        }
    }

    [GlobalCleanup]
    public void Cleanup() => _provider.Dispose();

    private sealed record BenchmarkRequest(int Value);

    private sealed class BenchmarkTask : IMuleTask<BenchmarkRequest>
    {
        public static MuleTaskKey Key => MuleTaskKey.From("benchmarks.scheduling.v1");

        public ValueTask ExecuteAsync(
            MuleTaskContext<BenchmarkRequest> context,
            CancellationToken cancellationToken = default)
            => ValueTask.CompletedTask;
    }
}
