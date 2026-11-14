namespace Mule.ControlPlane;

public sealed record ControlPlaneHeartbeat
{
    public required ControlPlaneAgentIdentity Agent { get; init; }

    public DateTimeOffset SentOnUtc { get; init; }

    public long LastAcknowledgedSequence { get; init; }

    public int PendingJournalEntries { get; init; }

    public DateTimeOffset? OldestJournalEntryOnUtc { get; init; }
}
