namespace Mule.CrowCast;

using global::CrowCast;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Mule.Dispatching;

internal sealed class CrowCastReconciliationService : BackgroundService
{
    private readonly ICrowCast _crowCast;
    private readonly IMulePendingWorkActivator _activator;
    private readonly MuleCrowCastOptions _options;

    public CrowCastReconciliationService(
        ICrowCast crowCast,
        IMulePendingWorkActivator activator,
        IOptions<MuleCrowCastOptions> options)
    {
        _crowCast = crowCast ?? throw new ArgumentNullException(nameof(crowCast));
        _activator = activator ?? throw new ArgumentNullException(nameof(activator));
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (_options.ReconciliationInterval == Timeout.InfiniteTimeSpan)
            return;

        try
        {
            while (true)
            {
                await Task.Delay(_options.ReconciliationInterval, stoppingToken);
                if (_crowCast.Coordinator == _crowCast.LocalNode)
                    _activator.SignalRecovery();
            }
        }
        catch (OperationCanceledException)
        {
        }
    }
}
