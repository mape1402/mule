namespace Mule.ControlPlane.Storage.EntityFrameworkCore;

public sealed class ControlPlaneStoredEvent
{
    public Ulid EventId { get; set; }
    public int ContractVersion { get; set; }
    public string ServiceId { get; set; }
    public string InstanceId { get; set; }
    public string Environment { get; set; }
    public string ApplicationVersion { get; set; }
    public long Sequence { get; set; }
    public ControlPlaneEventKind Kind { get; set; }
    public string PayloadType { get; set; }
    public int PayloadVersion { get; set; }
    public byte[] Payload { get; set; }
    public DateTimeOffset OccurredOnUtc { get; set; }
    public Ulid ActionId { get; set; }
    public string ActionKey { get; set; }
    public string Lane { get; set; }
    public string CorrelationId { get; set; }
    public string Metadata { get; set; }
}

public sealed class ControlPlaneActionProjection
{
    public string ServiceId { get; set; }
    public string Environment { get; set; }
    public Ulid ActionId { get; set; }
    public string InstanceId { get; set; }
    public string ActionKey { get; set; }
    public string Lane { get; set; }
    public string CorrelationId { get; set; }
    public string Tenant { get; set; }
    public string Resource { get; set; }
    public Ulid? ReplayOfActionId { get; set; }
    public Ulid? ReplayRootActionId { get; set; }
    public Ulid? ReplayActionId { get; set; }
    public int? ReplaySequence { get; set; }
    public DurableActionStatus Status { get; set; }
    public int Attempts { get; set; }
    public string LastError { get; set; }
    public DateTimeOffset CreatedOnUtc { get; set; }
    public DateTimeOffset UpdatedOnUtc { get; set; }
    public DateTimeOffset? NextAttemptOnUtc { get; set; }
    public DateTimeOffset? TerminalOnUtc { get; set; }
}

public sealed class ControlPlaneAgentRecord
{
    public string ServiceId { get; set; }
    public string Environment { get; set; }
    public string InstanceId { get; set; }
    public string ApplicationVersion { get; set; }
    public string Capabilities { get; set; }
    public DateTimeOffset LastSeenOnUtc { get; set; }
    public long LastAcknowledgedSequence { get; set; }
    public int PendingJournalEntries { get; set; }
    public DateTimeOffset? OldestJournalEntryOnUtc { get; set; }
}

public sealed class ControlPlaneCommandRecord
{
    public Ulid CommandId { get; set; }
    public Ulid ConcurrencyToken { get; set; } = Ulid.NewUlid();
    public Ulid DispatchToken { get; set; }
    public int ContractVersion { get; set; }
    public ControlPlaneCommandKind Kind { get; set; }
    public string ServiceId { get; set; }
    public string Environment { get; set; }
    public string TargetInstanceId { get; set; }
    public string DispatchedInstanceId { get; set; }
    public string PayloadType { get; set; }
    public int PayloadVersion { get; set; }
    public byte[] Payload { get; set; }
    public DateTimeOffset CreatedOnUtc { get; set; }
    public DateTimeOffset? ExpiresOnUtc { get; set; }
    public string RequestedBy { get; set; }
    public string Reason { get; set; }
    public ControlPlaneCommandStatus Status { get; set; }
    public DateTimeOffset? DispatchedOnUtc { get; set; }
    public DateTimeOffset? LeaseExpiresOnUtc { get; set; }
    public DateTimeOffset? ResultOnUtc { get; set; }
    public string ErrorCode { get; set; }
    public string ResultMessage { get; set; }
    public byte[] ResultPayload { get; set; }
}

public sealed class ControlPlaneActivityBucket
{
    public string ServiceId { get; set; }
    public string Environment { get; set; }
    public DateTimeOffset BucketOnUtc { get; set; }
    public long Created { get; set; }
    public long Completed { get; set; }
    public long Failed { get; set; }
    public long Cancelled { get; set; }
}
