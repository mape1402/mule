namespace Mule.Scheduling;

using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

internal sealed class MuleSchedulingHostedService : BackgroundService
{
    private readonly MuleSchedulingCoordinator _coordinator;
    private readonly MuleSchedulingSignal _signal;
    private readonly MuleSchedulingSettings _settings;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<MuleSchedulingHostedService> _logger;
    private DateTimeOffset _nextCleanupOnUtc;

    public MuleSchedulingHostedService(
        MuleSchedulingCoordinator coordinator,
        MuleSchedulingSignal signal,
        IOptions<MuleSchedulingSettings> settings,
        TimeProvider timeProvider,
        ILogger<MuleSchedulingHostedService> logger)
    {
        _coordinator = coordinator ?? throw new ArgumentNullException(nameof(coordinator));
        _signal = signal ?? throw new ArgumentNullException(nameof(signal));
        _settings = settings?.Value ?? throw new ArgumentNullException(nameof(settings));
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await _coordinator.RegisterDefaultsAsync(stoppingToken);
        _nextCleanupOnUtc = _timeProvider.GetUtcNow().Add(GetCleanupInterval());

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await DrainAsync(stoppingToken);
                if (_timeProvider.GetUtcNow() >= _nextCleanupOnUtc)
                {
                    await _coordinator.CleanupAsync(stoppingToken);
                    _nextCleanupOnUtc = _timeProvider.GetUtcNow().Add(GetCleanupInterval());
                }

                if (_settings.Mode == MuleSchedulingMode.Polling)
                {
                    await Task.Delay(GetPollingInterval(), _timeProvider, stoppingToken);
                    continue;
                }

                var next = GetWakeUpOnUtc(
                    await _coordinator.GetNextDueOnUtcAsync(stoppingToken),
                    _nextCleanupOnUtc);
                await _signal.WaitAsync(next, _timeProvider, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                _logger.LogError(exception, "Mule Scheduling background coordination failed.");
                await Task.Delay(GetRetryDelay(), _timeProvider, stoppingToken);
            }
        }
    }

    internal static DateTimeOffset GetWakeUpOnUtc(DateTimeOffset? nextWorkOnUtc, DateTimeOffset nextCleanupOnUtc)
    {
        if (nextWorkOnUtc is not { } workOnUtc) return nextCleanupOnUtc;
        return nextCleanupOnUtc < workOnUtc ? nextCleanupOnUtc : workOnUtc;
    }

    private async Task DrainAsync(CancellationToken cancellationToken)
    {
        while (await _coordinator.GenerateDueOccurrencesAsync(cancellationToken) >= Math.Max(1, _settings.ScheduleBatchSize))
            await Task.Yield();
        while (await _coordinator.MaterializePendingOccurrencesAsync(cancellationToken) >= Math.Max(1, _settings.OccurrenceBatchSize))
            await Task.Yield();
    }

    private TimeSpan GetPollingInterval()
        => _settings.PollingInterval > TimeSpan.Zero ? _settings.PollingInterval : TimeSpan.FromMinutes(1);

    private TimeSpan GetCleanupInterval()
        => _settings.CleanupInterval > TimeSpan.Zero ? _settings.CleanupInterval : TimeSpan.FromHours(1);

    private TimeSpan GetRetryDelay()
        => _settings.MaterializationRetryDelay > TimeSpan.Zero
            ? _settings.MaterializationRetryDelay
            : TimeSpan.FromSeconds(5);
}
