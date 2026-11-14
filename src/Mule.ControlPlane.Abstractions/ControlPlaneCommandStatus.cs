namespace Mule.ControlPlane;

public enum ControlPlaneCommandStatus
{
    Pending = 0,
    Dispatched = 1,
    Accepted = 2,
    Completed = 3,
    Failed = 4,
    Rejected = 5,
    Expired = 6
}
