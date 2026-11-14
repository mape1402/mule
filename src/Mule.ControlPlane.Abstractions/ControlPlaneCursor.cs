namespace Mule.ControlPlane;

public readonly record struct ControlPlaneCursor(long Sequence, Ulid EventId);
