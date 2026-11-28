namespace Mule.ExecutionPlans.ControlPlane;

public sealed class MuleExecutionPlansControlPlaneModule : IControlPlaneModule
{
    public string Name => "Mule Execution Plans";

    public IReadOnlyCollection<ContractType> EventTypes =>
    [
        MuleExecutionPlansControlPlaneContracts.PlanChanged,
        MuleExecutionPlansControlPlaneContracts.StepChanged
    ];

    public IReadOnlyCollection<ControlPlaneCommandKind> CommandKinds => Array.Empty<ControlPlaneCommandKind>();
}
