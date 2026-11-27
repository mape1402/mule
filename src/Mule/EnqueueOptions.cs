namespace Mule;

using System.Diagnostics;

public sealed class EnqueueOptions
{
    public string Lane { get; set; } = MuleSettings.DefaultLane;

    public string CorrelationId { get; set; }

    public string DeduplicationKey { get; set; }

    public int PayloadVersion { get; set; }

    public TenantKey? Tenant { get; set; }

    public ResourceKey? Resource { get; set; }

    public DateTimeOffset? DeadlineOnUtc { get; set; }

    public ActivityContext? TraceContext { get; set; }

    public IDictionary<string, string> Metadata { get; } = new Dictionary<string, string>();
}
