namespace Mule.ExecutionPlans;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

internal sealed class MuleExecutionPlanHostedService : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly MuleExecutionPlanSignal _signal;
    private readonly MuleExecutionPlansOptions _options;

    public MuleExecutionPlanHostedService(
        IServiceScopeFactory scopeFactory,
        MuleExecutionPlanSignal signal,
        IOptions<MuleExecutionPlansOptions> options)
    {
        _scopeFactory = scopeFactory ?? throw new ArgumentNullException(nameof(scopeFactory));
        _signal = signal ?? throw new ArgumentNullException(nameof(signal));
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await RecoverAsync(stoppingToken);
        while (true)
        {
            var planId = await _signal.WaitAsync(Normalize(_options.RecoveryInterval), stoppingToken);
            if (planId.HasValue) await AdvanceAsync(planId.Value, stoppingToken);
            else await RecoverAsync(stoppingToken);
        }
    }

    private async ValueTask RecoverAsync(CancellationToken cancellationToken)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();
        var store = scope.ServiceProvider.GetRequiredService<IMuleExecutionPlanStore>();
        foreach (var planId in await store.GetActivePlanIdsAsync(cancellationToken))
            await scope.ServiceProvider.GetRequiredService<MuleExecutionPlanEngine>().AdvanceAsync(planId, cancellationToken);
    }

    private async ValueTask AdvanceAsync(Ulid planId, CancellationToken cancellationToken)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<MuleExecutionPlanEngine>().AdvanceAsync(planId, cancellationToken);
    }

    private static TimeSpan Normalize(TimeSpan value) => value <= TimeSpan.Zero ? TimeSpan.FromSeconds(30) : value;
}
