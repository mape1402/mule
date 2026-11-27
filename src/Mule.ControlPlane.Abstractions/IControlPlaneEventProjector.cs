namespace Mule.ControlPlane;

public interface IControlPlaneEventProjector
{
    bool CanProject(ContractType eventType);

    ValueTask ProjectAsync(
        ControlPlaneEventEnvelope envelope,
        CancellationToken cancellationToken = default);
}
