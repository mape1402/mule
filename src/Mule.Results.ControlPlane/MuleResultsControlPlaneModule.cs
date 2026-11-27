namespace Mule.Results.ControlPlane;

public sealed class MuleResultsControlPlaneModule : IControlPlaneModule
{
    public string Name => "Mule Results";

    public IReadOnlyCollection<ContractType> EventTypes =>
    [
        MuleResultsControlPlaneContracts.ActionProgress,
        MuleResultsControlPlaneContracts.ActionResult
    ];

    public IReadOnlyCollection<ControlPlaneCommandKind> CommandKinds => Array.Empty<ControlPlaneCommandKind>();
}
