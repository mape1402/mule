namespace Mule.ControlPlane;

public interface IControlPlaneIngestion
{
    ValueTask<ControlPlaneEventAck> IngestAsync(
        ControlPlaneAgentIdentity agent,
        IReadOnlyCollection<ControlPlaneEventEnvelope> events,
        CancellationToken cancellationToken = default);

    ValueTask RecordHeartbeatAsync(
        ControlPlaneHeartbeat heartbeat,
        CancellationToken cancellationToken = default);

    ValueTask RecordCommandResultAsync(
        ControlPlaneCommandResult result,
        CancellationToken cancellationToken = default);
}
