namespace Mule.Dispatching;

using Mule.Diagnostics;

internal sealed class MulePendingWorkActivator : IMulePendingWorkActivator
{
    private readonly IMuleDispatchQueue _dispatchQueue;
    private readonly MuleSchedulerSignal _schedulerSignal;
    private readonly MuleRuntimeMetrics _metrics;
    private readonly TimeProvider _timeProvider;

    public MulePendingWorkActivator(
        IMuleDispatchQueue dispatchQueue,
        MuleSchedulerSignal schedulerSignal,
        MuleRuntimeMetrics metrics,
        TimeProvider timeProvider)
    {
        _dispatchQueue = dispatchQueue ?? throw new ArgumentNullException(nameof(dispatchQueue));
        _schedulerSignal = schedulerSignal ?? throw new ArgumentNullException(nameof(schedulerSignal));
        _metrics = metrics ?? throw new ArgumentNullException(nameof(metrics));
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
    }

    public bool TryActivate(MulePendingWork work)
    {
        ArgumentNullException.ThrowIfNull(work);

        if (work.AvailableOnUtc > _timeProvider.GetUtcNow())
        {
            _schedulerSignal.SignalRecoveryAt(work.AvailableOnUtc);
            return true;
        }

        if (_dispatchQueue.TryEnqueue(work.ActionId, work.Lane))
            return true;

        _metrics.RecordActivationOmitted();
        _schedulerSignal.SignalRecovery();
        return false;
    }

    public void SignalRecovery() => _schedulerSignal.SignalRecovery();
}
