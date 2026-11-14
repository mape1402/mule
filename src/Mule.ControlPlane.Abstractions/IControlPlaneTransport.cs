namespace Mule.ControlPlane;

public interface IControlPlaneTransport
{
    ValueTask<ControlPlaneEventAck> SendEventsAsync(
        ControlPlaneAgentIdentity agent,
        IReadOnlyCollection<ControlPlaneEventEnvelope> events,
        CancellationToken cancellationToken = default);

    ValueTask SendHeartbeatAsync(
        ControlPlaneHeartbeat heartbeat,
        CancellationToken cancellationToken = default);

    IAsyncEnumerable<ControlPlaneCommandEnvelope> ReadCommandsAsync(
        ControlPlaneAgentIdentity agent,
        CancellationToken cancellationToken = default);

    ValueTask SendCommandResultAsync(
        ControlPlaneCommandResult result,
        CancellationToken cancellationToken = default);
}
