namespace Mule.ControlPlane;

public sealed record CancelActionCommand(Ulid ActionId);

public sealed record ReplayActionCommand(
    Ulid ActionId,
    Ulid RequestId,
    string RequestedBy,
    string Reason = null,
    DateTimeOffset? ScheduleOnUtc = null,
    bool AllowParallelReplay = false);
