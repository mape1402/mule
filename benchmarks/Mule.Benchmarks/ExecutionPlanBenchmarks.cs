namespace Mule.Benchmarks;

using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Mule.Configuration;
using Mule.ExecutionPlans;

[MemoryDiagnoser]
[InvocationCount(16)]
public class ExecutionPlanBenchmarks
{
    private const int Operations = 100;
    private static readonly ExecutionPlanKey PlanKey = ExecutionPlanKey.From("benchmarks.checkout.v1");
    private static readonly ExecutionPlanStepKey Validate = ExecutionPlanStepKey.From("validate");
    private static readonly ExecutionPlanStepKey Reserve = ExecutionPlanStepKey.From("reserve");
    private static readonly ExecutionPlanStepKey Capture = ExecutionPlanStepKey.From("capture");
    private static readonly ActionKey ValidateAction = ActionKey.From("benchmarks.validate.v1");
    private static readonly ActionKey ReserveAction = ActionKey.From("benchmarks.reserve.v1");
    private static readonly ActionKey CaptureAction = ActionKey.From("benchmarks.capture.v1");
    private ServiceProvider _provider = null!;
    private IMuleExecutionPlanClient _plans = null!;
    private int _sequence;

    [GlobalSetup]
    public void Setup()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMule(mule => mule.UseInMemory().UseExecutionPlans());
        _provider = services.BuildServiceProvider();
        _plans = _provider.GetRequiredService<IMuleExecutionPlanClient>();
    }

    [Benchmark(OperationsPerInvoke = Operations)]
    public async Task StartOneHundredThreeStepPlans()
    {
        var start = Interlocked.Add(ref _sequence, Operations);
        for (var index = 0; index < Operations; index++)
        {
            var order = start + index;
            var request = new BenchmarkRequest(order);
            await _plans.StartAsync(
                PlanKey,
                plan => plan
                    .Step(Validate, ValidateAction, request)
                    .Step(Reserve, ReserveAction, request, Validate)
                    .Step(Capture, CaptureAction, request, Reserve),
                options => options.CorrelationId = $"benchmark-{order}");
        }
    }

    [GlobalCleanup]
    public void Cleanup() => _provider.Dispose();

    private sealed record BenchmarkRequest(int Order);
}
