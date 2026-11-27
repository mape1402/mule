namespace Mule.FastLane.Redis;

internal sealed class RedisActionEnvelope
{
    public Ulid Id { get; set; }

    public Ulid ConcurrencyToken { get; set; }

    public string Key { get; set; }

    public string Lane { get; set; }

    public string Payload { get; set; }

    public string PayloadType { get; set; }

    public int PayloadVersion { get; set; } = 1;

    public TenantKey? Tenant { get; set; }

    public ResourceKey? Resource { get; set; }

    public DateTimeOffset? DeadlineOnUtc { get; set; }

    public string Metadata { get; set; }

    public string CorrelationId { get; set; }

    public string DeduplicationKey { get; set; }

    public DurableActionStatus Status { get; set; }

    public int Attempts { get; set; }

    public string LastError { get; set; }

    public DateTimeOffset CreatedOnUtc { get; set; }

    public DateTimeOffset? LockedOnUtc { get; set; }

    public DateTimeOffset? StartedOnUtc { get; set; }

    public DateTimeOffset? NextAttemptOnUtc { get; set; }

    public DurableActionPendingReason PendingReason { get; set; }

    public string DeferralReasonCode { get; set; }

    public DateTimeOffset? CompletedOnUtc { get; set; }

    public DateTimeOffset? CancelledOnUtc { get; set; }

    public DateTimeOffset? TerminalOnUtc { get; set; }

    public bool IntentPersisted { get; set; }

    public Ulid? PersistedConcurrencyToken { get; set; }

    public bool IntentDirty { get; set; } = true;

    public bool IntentFlushing { get; set; }

    public DateTimeOffset? IntentFlushClaimedOnUtc { get; set; }

    public Ulid? IntentFlushToken { get; set; }

    public bool TerminalDirty { get; set; }

    public bool TerminalFlushed { get; set; }

    public bool TerminalFlushing { get; set; }

    public DurableAction ToAction()
        => new()
        {
            Id = Id,
            ConcurrencyToken = ConcurrencyToken,
            Key = ActionKey.From(Key),
            Lane = string.IsNullOrWhiteSpace(Lane) ? MuleSettings.DefaultLane : Lane,
            Payload = Payload,
            PayloadType = PayloadType,
            PayloadVersion = PayloadVersion,
            Tenant = Tenant,
            Resource = Resource,
            DeadlineOnUtc = DeadlineOnUtc,
            Metadata = Metadata,
            CorrelationId = CorrelationId,
            DeduplicationKey = DeduplicationKey,
            Status = Status,
            Attempts = Attempts,
            LastError = LastError,
            CreatedOnUtc = CreatedOnUtc,
            LockedOnUtc = LockedOnUtc,
            StartedOnUtc = StartedOnUtc,
            NextAttemptOnUtc = NextAttemptOnUtc,
            PendingReason = PendingReason,
            DeferralReasonCode = DeferralReasonCode,
            CompletedOnUtc = CompletedOnUtc,
            CancelledOnUtc = CancelledOnUtc,
            TerminalOnUtc = TerminalOnUtc
        };

    public static RedisActionEnvelope FromAction(DurableAction action)
        => new()
        {
            Id = action.Id,
            ConcurrencyToken = action.ConcurrencyToken,
            Key = action.Key.Value,
            Lane = string.IsNullOrWhiteSpace(action.Lane) ? MuleSettings.DefaultLane : action.Lane,
            Payload = action.Payload,
            PayloadType = action.PayloadType,
            PayloadVersion = action.PayloadVersion,
            Tenant = action.Tenant,
            Resource = action.Resource,
            DeadlineOnUtc = action.DeadlineOnUtc,
            Metadata = action.Metadata,
            CorrelationId = action.CorrelationId,
            DeduplicationKey = action.DeduplicationKey,
            Status = action.Status,
            Attempts = action.Attempts,
            LastError = action.LastError,
            CreatedOnUtc = action.CreatedOnUtc,
            LockedOnUtc = action.LockedOnUtc,
            StartedOnUtc = action.StartedOnUtc,
            NextAttemptOnUtc = action.NextAttemptOnUtc,
            PendingReason = action.PendingReason,
            DeferralReasonCode = action.DeferralReasonCode,
            CompletedOnUtc = action.CompletedOnUtc,
            CancelledOnUtc = action.CancelledOnUtc,
            TerminalOnUtc = action.TerminalOnUtc
        };
}
