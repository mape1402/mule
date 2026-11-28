namespace Mule.ExecutionPlans;

public sealed class MuleExecutionPlanOptions
{
    public string CorrelationId { get; set; }
    public TenantKey? Tenant { get; set; }
    public ResourceKey? Resource { get; set; }
    public MuleExecutionPlanFailureMode FailureMode { get; set; } = MuleExecutionPlanFailureMode.FailPlan;
}

public sealed class MuleExecutionPlanStepOptions
{
    public string Lane { get; set; }
    public int PayloadVersion { get; set; }
}

public sealed class MuleExecutionPlansOptions
{
    public int DispatchBatchSize { get; set; } = 100;
    public TimeSpan DispatchLockDuration { get; set; } = TimeSpan.FromMinutes(1);
    public TimeSpan RecoveryInterval { get; set; } = TimeSpan.FromSeconds(30);
}

public static class MuleExecutionPlanMetadata
{
    public const string PlanId = "mule.execution-plan.id";
    public const string StepKey = "mule.execution-plan.step";
}
