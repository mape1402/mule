namespace Mule.Results;

public sealed class MuleActionResult
{
    public Ulid ActionId { get; set; }
    public string ResultType { get; set; }
    public int ResultVersion { get; set; } = 1;
    public string Payload { get; set; }
    public DateTimeOffset CreatedOnUtc { get; set; }
    public DateTimeOffset UpdatedOnUtc { get; set; }
}

public sealed class MuleActionProgress
{
    public Ulid Id { get; set; } = Ulid.NewUlid();
    public Ulid ActionId { get; set; }
    public long Sequence { get; set; }
    public int? Percent { get; set; }
    public string Message { get; set; }
    public string ProgressType { get; set; }
    public int ProgressVersion { get; set; } = 1;
    public string Payload { get; set; }
    public DateTimeOffset OccurredOnUtc { get; set; }
}

public sealed class MuleActionProgressEvent
{
    public MuleActionProgressEvent(
        Ulid progressId,
        long sequence,
        int? percent,
        string message,
        string payloadType,
        int payloadVersion,
        string payload)
    {
        ProgressId = progressId;
        Sequence = sequence;
        Percent = percent;
        Message = message;
        PayloadType = payloadType;
        PayloadVersion = payloadVersion;
        Payload = payload;
    }

    public Ulid ProgressId { get; }
    public long Sequence { get; }
    public int? Percent { get; }
    public string Message { get; }
    public string PayloadType { get; }
    public int PayloadVersion { get; }
    public string Payload { get; }
}

public sealed class MuleActionResultEvent
{
    public MuleActionResultEvent(string payloadType, int payloadVersion, string payload)
    {
        PayloadType = payloadType;
        PayloadVersion = payloadVersion;
        Payload = payload;
    }

    public string PayloadType { get; }
    public int PayloadVersion { get; }
    public string Payload { get; }
}
