namespace Mule.ControlPlane;

public sealed record ControlPlaneActionQuery(
    int Page = 1,
    int PageSize = 25,
    string Search = null,
    DurableActionStatus? Status = null,
    string Lane = null,
    string ActionKey = null,
    ServiceId? ServiceId = null,
    EnvironmentId? Environment = null,
    bool Descending = true,
    ControlPlaneActionStatus? OperationalStatus = null)
{
    public DateTimeOffset? SinceUtc { get; init; }

    public TenantKey? Tenant { get; init; }

    public ResourceKey? Resource { get; init; }
}

public sealed record ControlPlaneActionPage(
    IReadOnlyCollection<ControlPlaneActionSummary> Items,
    long TotalCount,
    int Page,
    int PageSize);

public sealed record ControlPlaneActionSummary
{
    public required Ulid ActionId { get; init; }
    public required ServiceId ServiceId { get; init; }
    public required EnvironmentId Environment { get; init; }
    public required InstanceId InstanceId { get; init; }
    public required ActionKey ActionKey { get; init; }
    public string Lane { get; init; }
    public string TraceId { get; init; }
    public string CorrelationId { get; init; }
    public TenantKey? Tenant { get; init; }
    public ResourceKey? Resource { get; init; }
    public Ulid? ReplayOfActionId { get; init; }
    public Ulid? ReplayRootActionId { get; init; }
    public Ulid? ReplayActionId { get; init; }
    public int? ReplaySequence { get; init; }
    public DurableActionStatus Status { get; init; }
    public ControlPlaneActionStatus OperationalStatus { get; init; }
    public int Attempts { get; init; }
    public string LastError { get; init; }
    public DateTimeOffset CreatedOnUtc { get; init; }
    public DateTimeOffset? UpdatedOnUtc { get; init; }
    public DateTimeOffset? NextAttemptOnUtc { get; init; }
    public DateTimeOffset? TerminalOnUtc { get; init; }
}

public sealed record ControlPlaneDashboardSnapshot
{
    public long Pending { get; init; }
    public long Locked { get; init; }
    public long Completed { get; init; }
    public long Failed { get; init; }
    public long Cancelled { get; init; }
    public long ConnectedInstances { get; init; }
    public IReadOnlyDictionary<string, long> BacklogByLane { get; init; } = new Dictionary<string, long>();
    public IReadOnlyDictionary<string, long> FailuresByActionKey { get; init; } = new Dictionary<string, long>();
    public IReadOnlyCollection<ControlPlaneActivityPoint> Activity { get; init; } = Array.Empty<ControlPlaneActivityPoint>();
}

public sealed record ControlPlaneActivityPoint(
    DateTimeOffset BucketOnUtc,
    long Created,
    long Completed,
    long Failed,
    long Cancelled);

public sealed record ControlPlaneAgentSummary(
    ServiceId ServiceId,
    EnvironmentId Environment,
    InstanceId InstanceId,
    string ApplicationVersion,
    DateTimeOffset LastSeenOnUtc,
    long LastAcknowledgedSequence,
    int PendingJournalEntries,
    DateTimeOffset? OldestJournalEntryOnUtc);

public sealed record ControlPlaneCommandSummary(
    Ulid CommandId,
    ControlPlaneCommandKind Kind,
    ServiceId ServiceId,
    EnvironmentId Environment,
    InstanceId? TargetInstanceId,
    ControlPlaneCommandStatus Status,
    DateTimeOffset CreatedOnUtc,
    DateTimeOffset? ResultOnUtc,
    string RequestedBy,
    string ErrorCode,
    string Message,
    Ulid? RelatedActionId = null,
    string TraceId = null,
    string CorrelationId = null);

public interface IControlPlaneQueryService
{
    ValueTask<ControlPlaneActionPage> GetActionsAsync(
        ControlPlaneActionQuery query,
        CancellationToken cancellationToken = default);

    ValueTask<ControlPlaneActionSummary> GetActionAsync(
        Ulid actionId,
        CancellationToken cancellationToken = default);

    ValueTask<IReadOnlyCollection<ControlPlaneEventEnvelope>> GetActionEventsAsync(
        Ulid actionId,
        CancellationToken cancellationToken = default);

    ValueTask<ControlPlaneDashboardSnapshot> GetDashboardAsync(
        ServiceId? serviceId = null,
        EnvironmentId? environment = null,
        CancellationToken cancellationToken = default);

    ValueTask<ControlPlaneDashboardSnapshot> GetDashboardAsync(
        ServiceId? serviceId,
        EnvironmentId? environment,
        DateTimeOffset sinceUtc,
        CancellationToken cancellationToken = default)
        => GetDashboardAsync(serviceId, environment, cancellationToken);

    ValueTask<IReadOnlyCollection<ControlPlaneAgentSummary>> GetAgentsAsync(
        ServiceId? serviceId = null,
        EnvironmentId? environment = null,
        CancellationToken cancellationToken = default);

    async ValueTask<IReadOnlyCollection<ControlPlaneAgentSummary>> GetAgentsAsync(
        ServiceId? serviceId,
        EnvironmentId? environment,
        DateTimeOffset sinceUtc,
        CancellationToken cancellationToken = default)
        => (await GetAgentsAsync(serviceId, environment, cancellationToken))
            .Where(item => item.LastSeenOnUtc >= sinceUtc)
            .ToArray();

    ValueTask<IReadOnlyCollection<ControlPlaneCommandSummary>> GetCommandsAsync(
        int take = 100,
        CancellationToken cancellationToken = default);

    async ValueTask<IReadOnlyCollection<ControlPlaneCommandSummary>> GetCommandsAsync(
        int take,
        DateTimeOffset sinceUtc,
        CancellationToken cancellationToken = default)
        => (await GetCommandsAsync(take, cancellationToken))
            .Where(item => item.CreatedOnUtc >= sinceUtc)
            .ToArray();
}
