namespace Mule.Governance.ControlPlane;

public sealed class MuleGovernanceControlPlaneModule : IControlPlaneModule
{
    public string Name => "Mule Governance";

    public IReadOnlyCollection<ContractType> EventTypes =>
    [
        MuleGovernanceControlPlaneContracts.Snapshot,
        MuleGovernanceControlPlaneContracts.Throttled,
        MuleGovernanceControlPlaneContracts.CircuitOpened
    ];

    public IReadOnlyCollection<ControlPlaneCommandKind> CommandKinds => [ControlPlaneCommandKind.Extension];
}
