namespace Mule.Lifecycle;

public sealed record MuleLifecycleEvent
{
    public required MuleLifecycleEventKind Kind { get; init; }
    public Ulid ActionId { get; init; }
    public ActionKey ActionKey { get; init; }
    public string Lane { get; init; }
    public string CorrelationId { get; init; }
    public DateTimeOffset OccurredOnUtc { get; init; }
    public object Payload { get; init; }
    public IReadOnlyDictionary<string, string> Metadata { get; init; } = new Dictionary<string, string>();
}
