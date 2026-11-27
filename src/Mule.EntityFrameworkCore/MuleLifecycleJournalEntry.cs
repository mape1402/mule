namespace Mule.EntityFrameworkCore;

using Mule.Lifecycle;

public sealed class MuleLifecycleJournalEntry
{
    public Ulid EventId { get; set; }
    public long Sequence { get; set; }
    public string ServiceId { get; set; }
    public string Environment { get; set; }
    public string InstanceId { get; set; }
    public string ApplicationVersion { get; set; }
    public MuleLifecycleEventKind Kind { get; set; }
    public string PayloadType { get; set; }
    public Ulid ActionId { get; set; }
    public string ActionKey { get; set; }
    public string Lane { get; set; }
    public string CorrelationId { get; set; }
    public DateTimeOffset OccurredOnUtc { get; set; }
    public byte[] Payload { get; set; }
    public string Metadata { get; set; }
}
