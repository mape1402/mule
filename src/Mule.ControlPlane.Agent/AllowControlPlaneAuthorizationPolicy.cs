namespace Mule.ControlPlane.Agent;

internal sealed class AllowControlPlaneAuthorizationPolicy : IControlPlaneAuthorizationPolicy
{
    public ValueTask<bool> CanExecuteAsync(ControlPlaneCommandEnvelope command, CancellationToken cancellationToken = default)
        => ValueTask.FromResult(true);
}
