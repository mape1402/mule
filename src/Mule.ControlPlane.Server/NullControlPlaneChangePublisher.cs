namespace Mule.ControlPlane.Server;

internal sealed class NullControlPlaneChangePublisher : IControlPlaneChangePublisher
{
    public ValueTask PublishAsync(ControlPlaneChange change, CancellationToken cancellationToken = default)
        => ValueTask.CompletedTask;
}
