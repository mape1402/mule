namespace Mule.ControlPlane.Agent;

public interface IControlPlaneJournal
{
    ValueTask<ControlPlaneEventEnvelope> AppendAsync(
        ControlPlaneEventEnvelope envelope,
        CancellationToken cancellationToken = default);

    ValueTask<IReadOnlyCollection<ControlPlaneEventEnvelope>> ReadPendingAsync(
        int batchSize,
        CancellationToken cancellationToken = default);

    ValueTask AcknowledgeAsync(
        ControlPlaneEventAck acknowledgement,
        CancellationToken cancellationToken = default);

    ValueTask<ControlPlaneJournalState> GetStateAsync(CancellationToken cancellationToken = default);
}

public sealed record ControlPlaneJournalState(
    long LastAcknowledgedSequence,
    int PendingEntries,
    DateTimeOffset? OldestPendingOnUtc);
