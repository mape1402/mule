namespace Mule.Recovery.ControlPlane;

public sealed record MuleRecoveryQuery(
    DateTimeOffset SinceUtc,
    string Search = null,
    string Lane = null,
    string ActionKey = null,
    ServiceId? ServiceId = null,
    EnvironmentId? Environment = null,
    int Take = 200);

public sealed record MuleRecoveryCandidate(
    Ulid ActionId,
    ServiceId ServiceId,
    EnvironmentId Environment,
    InstanceId InstanceId,
    ActionKey ActionKey,
    string Lane,
    string TraceId,
    string CorrelationId,
    int Attempts,
    string Error,
    string FailureFingerprint,
    DateTimeOffset? FailedOnUtc,
    bool Eligible,
    string IneligibleReason,
    Ulid? ReplayActionId);

public sealed record MuleRecoveryFailureGroup(
    string FailureFingerprint,
    ActionKey ActionKey,
    string Error,
    int Count);

public sealed record MuleRecoveryPreview(
    long TotalFailures,
    int Returned,
    int Eligible,
    IReadOnlyCollection<MuleRecoveryCandidate> Candidates,
    IReadOnlyCollection<MuleRecoveryFailureGroup> Groups);

public sealed record MuleRecoveryBatchRequest(
    IReadOnlyCollection<Ulid> ActionIds,
    string RequestedBy,
    string Reason = null,
    bool AllowParallelReplay = false,
    DateTimeOffset? ScheduleOnUtc = null);

public enum MuleRecoveryBatchItemStatus
{
    Rejected = 0,
    Queued = 1,
    Completed = 2,
    Failed = 3
}

public sealed record MuleRecoveryBatchItem(
    Ulid ActionId,
    Ulid? CommandId,
    MuleRecoveryBatchItemStatus Status,
    string Message);

public sealed record MuleRecoveryBatch(
    Ulid BatchId,
    string RequestedBy,
    string Reason,
    DateTimeOffset CreatedOnUtc,
    IReadOnlyCollection<MuleRecoveryBatchItem> Items)
{
    public int Queued => Items.Count(item => item.Status == MuleRecoveryBatchItemStatus.Queued);
    public int Completed => Items.Count(item => item.Status == MuleRecoveryBatchItemStatus.Completed);
    public int Failed => Items.Count(item => item.Status == MuleRecoveryBatchItemStatus.Failed);
    public int Rejected => Items.Count(item => item.Status == MuleRecoveryBatchItemStatus.Rejected);
}

public interface IMuleRecoveryWorkbench
{
    ValueTask<MuleRecoveryPreview> PreviewAsync(
        MuleRecoveryQuery query,
        CancellationToken cancellationToken = default);

    ValueTask<MuleRecoveryBatch> ExecuteAsync(
        MuleRecoveryBatchRequest request,
        CancellationToken cancellationToken = default);

    ValueTask<MuleRecoveryBatch> GetBatchAsync(
        Ulid batchId,
        CancellationToken cancellationToken = default);

    ValueTask<IReadOnlyCollection<MuleRecoveryBatch>> GetRecentBatchesAsync(
        CancellationToken cancellationToken = default);
}
