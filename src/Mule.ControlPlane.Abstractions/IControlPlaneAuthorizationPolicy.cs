namespace Mule.ControlPlane;

public interface IControlPlaneAuthorizationPolicy
{
    ValueTask<bool> CanExecuteAsync(
        ControlPlaneCommandEnvelope command,
        CancellationToken cancellationToken = default);
}
