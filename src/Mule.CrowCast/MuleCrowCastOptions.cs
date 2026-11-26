namespace Mule.CrowCast;

public sealed class MuleCrowCastOptions
{
    public string StorageNamespace { get; set; } = "default";

    public int BufferCapacity { get; set; } = 8_192;

    public int BatchSize { get; set; } = 512;

    public TimeSpan BatchWindow { get; set; } = TimeSpan.FromMilliseconds(10);

    public TimeSpan ReconciliationInterval { get; set; } = Timeout.InfiniteTimeSpan;

    public bool NotifyOnQueueOverflow { get; set; } = true;

    public bool NotifyOnRetry { get; set; } = true;

    public bool NotifyOnDeferral { get; set; } = true;
}
