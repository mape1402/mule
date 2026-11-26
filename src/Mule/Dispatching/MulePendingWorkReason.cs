namespace Mule.Dispatching;

public enum MulePendingWorkReason
{
    QueueOverflow = 0,
    Retry = 1,
    Deferred = 2,
    ReplicaRecovery = 3
}
