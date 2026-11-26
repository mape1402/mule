namespace Mule.ControlPlane;

public interface IControlPlaneCommandSource
{
    IAsyncEnumerable<ControlPlaneCommandEnvelope> ReadAsync(
        ControlPlaneAgentIdentity agent,
        CancellationToken cancellationToken = default);
}
