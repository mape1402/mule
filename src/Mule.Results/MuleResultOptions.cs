namespace Mule.Results;

public sealed class MuleResultOptions
{
    public int Version { get; set; } = 1;
}

public sealed class MuleProgressOptions
{
    public int? Percent { get; set; }
    public string Message { get; set; }
    public int Version { get; set; } = 1;
}

public sealed class MuleResultsOptions
{
    public bool IncludePayloadInLifecycleEvents { get; set; }
    public int MaximumLifecyclePayloadLength { get; set; } = 64 * 1024;
}
