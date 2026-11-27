namespace Mule;

public readonly record struct MuleCleanupPartition(
    string Lane,
    DurableActionStatus Status,
    DateTimeOffset OldestTerminalOnUtc);
