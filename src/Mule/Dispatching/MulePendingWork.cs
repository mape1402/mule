namespace Mule.Dispatching;

public sealed record MulePendingWork(
    Ulid ActionId,
    string Lane,
    DateTimeOffset AvailableOnUtc,
    MulePendingWorkReason Reason);
