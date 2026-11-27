namespace Mule.Scheduling.Testing;

using Mule.Scheduling;

internal sealed class MuleSchedulingTestHarness : IMuleSchedulingTestHarness
{
    private readonly MuleSchedulingCoordinator _coordinator;
    private readonly IMuleSchedulingStorage _storage;
    private readonly SemaphoreSlim _initialization = new(1, 1);
    private bool _initialized;

    public MuleSchedulingTestHarness(
        MuleSchedulingManualTimeProvider time,
        MuleSchedulingCoordinator coordinator,
        IMuleSchedulingStorage storage)
    {
        Time = time ?? throw new ArgumentNullException(nameof(time));
        _coordinator = coordinator ?? throw new ArgumentNullException(nameof(coordinator));
        _storage = storage ?? throw new ArgumentNullException(nameof(storage));
    }

    public MuleSchedulingManualTimeProvider Time { get; }

    public async Task<MuleSchedulingRunResult> RunDueAsync(CancellationToken cancellationToken = default)
    {
        await EnsureInitializedAsync(cancellationToken);
        var generated = 0;
        var materialized = 0;
        int count;
        do
        {
            count = await _coordinator.GenerateDueOccurrencesAsync(cancellationToken);
            generated += count;
        } while (count > 0);
        do
        {
            count = await _coordinator.MaterializePendingOccurrencesAsync(cancellationToken);
            materialized += count;
        } while (count > 0);
        return new(generated, materialized);
    }

    public async Task<MuleSchedulingRunResult> AdvanceAsync(
        TimeSpan amount,
        CancellationToken cancellationToken = default)
    {
        Time.Advance(amount);
        return await RunDueAsync(cancellationToken);
    }

    public ValueTask<MuleSchedule> FindScheduleAsync(MuleTaskName name, CancellationToken cancellationToken = default)
        => _storage.FindScheduleAsync(name, cancellationToken);

    public ValueTask<MuleTaskOccurrence> FindOccurrenceAsync(Ulid occurrenceId, CancellationToken cancellationToken = default)
        => _storage.FindOccurrenceAsync(occurrenceId, cancellationToken);

    public async Task<MuleTaskOccurrence> WaitForOccurrenceAsync(
        Ulid occurrenceId,
        MuleTaskOccurrenceStatus status,
        TimeSpan? timeout = null,
        CancellationToken cancellationToken = default)
    {
        using var timeoutSource = new CancellationTokenSource(timeout ?? TimeSpan.FromSeconds(5));
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(timeoutSource.Token, cancellationToken);
        try
        {
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var occurrence = await _storage.FindOccurrenceAsync(occurrenceId, linked.Token);
                if (occurrence?.Status == status) return occurrence;
                await Task.Delay(TimeSpan.FromMilliseconds(10), linked.Token);
            }
        }
        catch (OperationCanceledException) when (timeoutSource.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
        }
        cancellationToken.ThrowIfCancellationRequested();
        throw new TimeoutException($"Mule task occurrence '{occurrenceId}' with status '{status}' was not observed before the timeout.");
    }

    private async Task EnsureInitializedAsync(CancellationToken cancellationToken)
    {
        if (_initialized) return;
        await _initialization.WaitAsync(cancellationToken);
        try
        {
            if (_initialized) return;
            await _coordinator.RegisterDefaultsAsync(cancellationToken);
            _initialized = true;
        }
        finally
        {
            _initialization.Release();
        }
    }
}
