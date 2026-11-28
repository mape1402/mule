namespace Mule.ExecutionPlans.ControlPlane;

public static class MuleExecutionPlansControlPlaneContracts
{
    public const string Capability = "mule-execution-plans-v1";
    public static readonly ContractType PlanChanged = ContractType.From("mule.executionplanchanged.v1");
    public static readonly ContractType StepChanged = ContractType.From("mule.executionplanstepchanged.v1");
}
