namespace Mule.ControlPlane;

public enum ControlPlaneActionStatus
{
    Pending = 0,
    Locked = 1,
    Completed = 2,
    Failed = 3,
    Cancelled = 4,
    Replayed = 5
}
