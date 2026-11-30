namespace Mule.Results.ControlPlane;

public sealed class MuleResultActionSummary
{
    public ServiceId ServiceId { get; init; }
    public EnvironmentId Environment { get; init; }
    public InstanceId InstanceId { get; init; }
    public Ulid ActionId { get; init; }
    public ActionKey ActionKey { get; init; }
    public string Lane { get; init; }
    public string CorrelationId { get; init; }
    public TenantKey? Tenant { get; init; }
    public ResourceKey? Resource { get; init; }
    public int ProgressEntries { get; init; }
    public int? LatestPercent { get; init; }
    public string LatestMessage { get; init; }
    public string ResultType { get; init; }
    public int? ResultVersion { get; init; }
    public bool HasResult { get; init; }
    public ControlPlaneActionStatus Status { get; init; }
    public DateTimeOffset UpdatedOnUtc { get; init; }
}

public sealed class MuleResultActionDetails
{
    public MuleResultActionSummary Action { get; init; }
    public MuleActionResultEvent Result { get; init; }
    public IReadOnlyCollection<MuleActionProgressEvent> Progress { get; init; } = Array.Empty<MuleActionProgressEvent>();
}

public interface IMuleResultsControlPlaneQueryService
{
    ValueTask<IReadOnlyCollection<MuleResultActionSummary>> GetActionsAsync(
        DateTimeOffset sinceUtc,
        string search = null,
        TenantKey? tenant = null,
        ResourceKey? resource = null,
        CancellationToken cancellationToken = default);

    ValueTask<MuleResultActionDetails> GetActionAsync(
        Ulid actionId,
        CancellationToken cancellationToken = default);
}
