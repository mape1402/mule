namespace Mule.Recovery.ControlPlane;

public sealed class MuleRecoveryControlPlaneModule : IControlPlaneModule
{
    public string Name => "Mule Recovery Workbench";

    public IReadOnlyCollection<ContractType> EventTypes => Array.Empty<ContractType>();

    public IReadOnlyCollection<ControlPlaneCommandKind> CommandKinds => [ControlPlaneCommandKind.ReplayAction];
}
