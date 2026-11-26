namespace Mule.Benchmarks;

using BenchmarkDotNet.Attributes;
using global::CrowCast.Membership;
using Mule.CrowCast;

[MemoryDiagnoser]
public class CrowCastRoutingBenchmarks
{
    private Ulid _actionId;
    private Ulid[] _batch = null!;
    private CrowCastNodeIdentity[] _targets = null!;

    [Params(2, 8, 32)]
    public int ReplicaCount { get; set; }

    [GlobalSetup]
    public void Setup()
    {
        _actionId = Ulid.NewUlid();
        _batch = Enumerable.Range(0, 256).Select(_ => Ulid.NewUlid()).ToArray();
        _targets = Enumerable.Range(0, ReplicaCount)
            .Select(_ => CrowCastNodeIdentity.New())
            .ToArray();
    }

    [Benchmark(Baseline = true)]
    public CrowCastNodeIdentity RouteSingle()
        => CrowCastPendingWorkPublisher.SelectTarget(_actionId, _targets);

    [Benchmark(OperationsPerInvoke = 256)]
    public CrowCastNodeIdentity RouteBatch256()
    {
        CrowCastNodeIdentity selected = null!;
        foreach (var actionId in _batch)
            selected = CrowCastPendingWorkPublisher.SelectTarget(actionId, _targets);
        return selected;
    }
}
