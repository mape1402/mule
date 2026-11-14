namespace Mule.ControlPlane.Server;

public interface IControlPlaneServerStore
{
    ValueTask<ControlPlaneEventAck> IngestAsync(
        ControlPlaneAgentIdentity agent,
        IReadOnlyCollection<ControlPlaneEventEnvelope> events,
        CancellationToken cancellationToken = default);

    ValueTask RecordHeartbeatAsync(
        ControlPlaneHeartbeat heartbeat,
        CancellationToken cancellationToken = default);

    ValueTask<ControlPlaneCommandEnvelope> AddCommandAsync(
        ControlPlaneCommandEnvelope command,
        CancellationToken cancellationToken = default);

    ValueTask<IReadOnlyCollection<ControlPlaneCommandEnvelope>> ClaimCommandsAsync(
        ControlPlaneAgentIdentity agent,
        int batchSize,
        DateTimeOffset now,
        CancellationToken cancellationToken = default);

    ValueTask RecordCommandResultAsync(
        ControlPlaneCommandResult result,
        CancellationToken cancellationToken = default);

    ValueTask<ControlPlaneCommandResult> GetCommandResultAsync(
        Ulid commandId,
        CancellationToken cancellationToken = default);
}
