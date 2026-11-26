namespace Mule.Dispatching;

public interface IMulePendingWorkActivator
{
    bool TryActivate(MulePendingWork work);

    void SignalRecovery();
}
