namespace Mule.Dispatching;

internal sealed class NoopMulePendingWorkNotifier : IMulePendingWorkNotifier
{
    public bool TryNotify(MulePendingWork work) => false;
}
