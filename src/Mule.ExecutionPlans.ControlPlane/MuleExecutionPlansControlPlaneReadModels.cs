namespace Mule.ExecutionPlans.ControlPlane;

public sealed class MuleExecutionPlanSummary
{
    public ServiceId ServiceId { get; init; }
    public EnvironmentId Environment { get; init; }
    public InstanceId InstanceId { get; init; }
    public Ulid PlanId { get; init; }
    public string PlanKey { get; init; }
    public MuleExecutionPlanStatus Status { get; init; }
    public string CorrelationId { get; init; }
    public TenantKey? Tenant { get; init; }
    public ResourceKey? Resource { get; init; }
    public string Error { get; init; }
    public int TotalSteps { get; init; }
    public int CompletedSteps { get; init; }
    public int FailedSteps { get; init; }
    public int ActiveSteps { get; init; }
    public DateTimeOffset UpdatedOnUtc { get; init; }
}

public sealed class MuleExecutionPlanStepSummary
{
    public Ulid StepId { get; init; }
    public string StepKey { get; init; }
    public ActionKey ActionKey { get; init; }
    public Ulid? ActionId { get; init; }
    public string Lane { get; init; }
    public MuleExecutionPlanStepStatus Status { get; init; }
    public IReadOnlyCollection<string> DependsOn { get; init; } = Array.Empty<string>();
    public string Error { get; init; }
    public DateTimeOffset UpdatedOnUtc { get; init; }
}

public sealed class MuleExecutionPlanDetails
{
    public MuleExecutionPlanSummary Plan { get; init; }
    public IReadOnlyCollection<MuleExecutionPlanStepSummary> Steps { get; init; }
        = Array.Empty<MuleExecutionPlanStepSummary>();
}

public interface IMuleExecutionPlansControlPlaneQueryService
{
    ValueTask<IReadOnlyCollection<MuleExecutionPlanSummary>> GetPlansAsync(
        DateTimeOffset sinceUtc,
        string search = null,
        MuleExecutionPlanStatus? status = null,
        TenantKey? tenant = null,
        ResourceKey? resource = null,
        CancellationToken cancellationToken = default);

    ValueTask<MuleExecutionPlanDetails> GetPlanAsync(
        Ulid planId,
        CancellationToken cancellationToken = default);
}
