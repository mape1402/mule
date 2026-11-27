namespace Mule.Benchmarks;

using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Mule.Diagnostics;
using Mule.InMemory;

[MemoryDiagnoser]
public class CleanupBenchmarks
{
    private ServiceProvider _provider = null!;
    private IMuleCleanupStorage _cleanup = null!;
    private DateTimeOffset _cutoff;

    [Params(1_000, 10_000)]
    public int ActionCount { get; set; }

    [Params(100, 1_000)]
    public int BatchSize { get; set; }

    [IterationSetup]
    public void SetupIteration()
    {
        _provider?.Dispose();
        var services = new ServiceCollection();
        services.AddOptions<MuleSettings>();
        services.AddSingleton<MuleRuntimeMetrics>();
        services.UseInMemoryMule();
        _provider = services.BuildServiceProvider();
        var storage = _provider.GetRequiredService<IMuleStorage>();
        _cleanup = (IMuleCleanupStorage)storage;
        var now = DateTimeOffset.UtcNow;
        _cutoff = now.AddDays(-1);
        var actions = Enumerable.Range(0, ActionCount)
            .Select(index => CreateAction(index, now))
            .ToArray();
        storage.AddRangeAsync(actions).GetAwaiter().GetResult();
        storage.SaveChangesAsync().GetAwaiter().GetResult();
    }

    [Benchmark]
    public Task<IReadOnlyCollection<MuleCleanupPartition>> ReadPartitions()
        => _cleanup.ReadCleanupPartitionsAsync();

    [Benchmark]
    public Task<int> CleanBatch()
        => _cleanup.CleanAsync(new MuleCleanupRequest(
            "payments",
            DurableActionStatus.Completed,
            _cutoff,
            BatchSize));

    [IterationCleanup]
    public void CleanupIteration()
    {
        _provider?.Dispose();
        _provider = null!;
    }

    private static DurableAction CreateAction(int index, DateTimeOffset now)
    {
        var completed = index % 4 != 0;
        var lane = index % 3 == 0 ? "payments" : "notifications";
        var terminalOnUtc = completed
            ? now.AddDays(index % 5 == 0 ? -3 : -2)
            : now.AddHours(-1);
        return new DurableAction
        {
            Key = ActionKey.From("benchmarks.cleanup.v1"),
            Lane = lane,
            Payload = "{}",
            PayloadType = "CleanupPayload",
            Status = completed ? DurableActionStatus.Completed : DurableActionStatus.Failed,
            CreatedOnUtc = terminalOnUtc.AddMinutes(-1),
            CompletedOnUtc = completed ? terminalOnUtc : null,
            TerminalOnUtc = terminalOnUtc
        };
    }
}
