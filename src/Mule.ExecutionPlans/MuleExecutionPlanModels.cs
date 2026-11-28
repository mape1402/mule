namespace Mule.ExecutionPlans;

public enum MuleExecutionPlanStatus
{
    Running = 0,
    Completed = 1,
    Failed = 2,
    Cancelled = 3
}

public enum MuleExecutionPlanStepStatus
{
    Pending = 0,
    Dispatching = 1,
    Enqueued = 2,
    Completed = 3,
    Failed = 4,
    Cancelled = 5,
    Skipped = 6
}

public enum MuleExecutionPlanFailureMode
{
    FailPlan = 0,
    ContinueIndependentBranches = 1
}

public sealed class MuleExecutionPlan
{
    public Ulid Id { get; set; } = Ulid.NewUlid();
    public Ulid ConcurrencyToken { get; set; } = Ulid.NewUlid();
    public ExecutionPlanKey Key { get; set; }
    public MuleExecutionPlanStatus Status { get; set; }
    public MuleExecutionPlanFailureMode FailureMode { get; set; }
    public string CorrelationId { get; set; }
    public TenantKey? Tenant { get; set; }
    public ResourceKey? Resource { get; set; }
    public string Error { get; set; }
    public DateTimeOffset CreatedOnUtc { get; set; }
    public DateTimeOffset UpdatedOnUtc { get; set; }
    public DateTimeOffset? CompletedOnUtc { get; set; }
}

public sealed class MuleExecutionPlanStep
{
    public Ulid Id { get; set; } = Ulid.NewUlid();
    public Ulid ConcurrencyToken { get; set; } = Ulid.NewUlid();
    public Ulid PlanId { get; set; }
    public ExecutionPlanStepKey Key { get; set; }
    public ActionKey ActionKey { get; set; }
    public string Dependencies { get; set; } = "[]";
    public string Payload { get; set; }
    public string PayloadType { get; set; }
    public string PayloadClrType { get; set; }
    public int PayloadVersion { get; set; } = 1;
    public string Lane { get; set; }
    public MuleExecutionPlanStepStatus Status { get; set; }
    public Ulid? ActionId { get; set; }
    public Ulid? DispatchToken { get; set; }
    public DateTimeOffset? LockedUntilUtc { get; set; }
    public string Error { get; set; }
    public DateTimeOffset CreatedOnUtc { get; set; }
    public DateTimeOffset UpdatedOnUtc { get; set; }
    public DateTimeOffset? CompletedOnUtc { get; set; }
}

public sealed class MuleExecutionPlanSnapshot
{
    public MuleExecutionPlan Plan { get; init; }
    public IReadOnlyCollection<MuleExecutionPlanStep> Steps { get; init; } = Array.Empty<MuleExecutionPlanStep>();
}

public sealed class MuleExecutionPlanTransition
{
    public bool Changed { get; init; }
    public MuleExecutionPlan Plan { get; init; }
    public MuleExecutionPlanStep Step { get; init; }
}

public sealed class MuleExecutionPlanChangedEvent
{
    public MuleExecutionPlanChangedEvent(
        Ulid planId,
        string planKey,
        MuleExecutionPlanStatus status,
        string correlationId,
        string tenant,
        string resource,
        string error,
        DateTimeOffset updatedOnUtc)
    {
        PlanId = planId;
        PlanKey = planKey;
        Status = status;
        CorrelationId = correlationId;
        Tenant = tenant;
        Resource = resource;
        Error = error;
        UpdatedOnUtc = updatedOnUtc;
    }

    public Ulid PlanId { get; }
    public string PlanKey { get; }
    public MuleExecutionPlanStatus Status { get; }
    public string CorrelationId { get; }
    public string Tenant { get; }
    public string Resource { get; }
    public string Error { get; }
    public DateTimeOffset UpdatedOnUtc { get; }
}

public sealed class MuleExecutionPlanStepChangedEvent
{
    public MuleExecutionPlanStepChangedEvent(
        Ulid planId,
        Ulid stepId,
        string stepKey,
        string actionKey,
        Ulid? actionId,
        MuleExecutionPlanStepStatus status,
        string error,
        DateTimeOffset updatedOnUtc,
        IReadOnlyCollection<string> dependsOn = null,
        string lane = null)
    {
        PlanId = planId;
        StepId = stepId;
        StepKey = stepKey;
        ActionKey = actionKey;
        ActionId = actionId;
        Status = status;
        Error = error;
        UpdatedOnUtc = updatedOnUtc;
        DependsOn = dependsOn ?? Array.Empty<string>();
        Lane = lane;
    }

    public Ulid PlanId { get; }
    public Ulid StepId { get; }
    public string StepKey { get; }
    public string ActionKey { get; }
    public Ulid? ActionId { get; }
    public MuleExecutionPlanStepStatus Status { get; }
    public string Error { get; }
    public DateTimeOffset UpdatedOnUtc { get; }
    public IReadOnlyCollection<string> DependsOn { get; }
    public string Lane { get; }
}
