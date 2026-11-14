namespace Mule.ControlPlane.Server;

public interface IControlPlaneChangePublisher
{
    ValueTask PublishAsync(
        ControlPlaneChange change,
        CancellationToken cancellationToken = default);
}

public sealed record ControlPlaneChange(
    string Scope,
    ServiceId ServiceId,
    EnvironmentId Environment,
    Ulid ActionId = default);
