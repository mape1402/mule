namespace Mule.Dispatching;

public interface IMulePendingWorkNotifier
{
    bool TryNotify(MulePendingWork work);
}
