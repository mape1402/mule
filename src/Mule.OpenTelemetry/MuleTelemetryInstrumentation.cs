namespace Mule.OpenTelemetry;

using System.Diagnostics;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.Options;

internal sealed class MuleTelemetryInstrumentation : IDisposable
{
    public MuleTelemetryInstrumentation(IOptions<MuleOpenTelemetryOptions> options)
    {
        ArgumentNullException.ThrowIfNull(options);
        var value = options.Value;
        Options = value;
        var sourceName = string.IsNullOrWhiteSpace(value.ActivitySourceName)
            ? MuleTelemetryNames.ActivitySource
            : value.ActivitySourceName.Trim();
        var meterName = string.IsNullOrWhiteSpace(value.MeterName)
            ? MuleTelemetryNames.Meter
            : value.MeterName.Trim();
        Activities = new ActivitySource(sourceName);
        Meter = new Meter(meterName);
        Enqueued = Meter.CreateCounter<long>("mule.actions.enqueued", unit: "{action}");
        Attempts = Meter.CreateCounter<long>("mule.actions.attempted", unit: "{attempt}");
        AttemptFailures = Meter.CreateCounter<long>("mule.actions.attempt_failures", unit: "{attempt}");
        Retries = Meter.CreateCounter<long>("mule.actions.retries", unit: "{retry}");
        Completed = Meter.CreateCounter<long>("mule.actions.completed", unit: "{action}");
        Failed = Meter.CreateCounter<long>("mule.actions.failed", unit: "{action}");
        Cancelled = Meter.CreateCounter<long>("mule.actions.cancelled", unit: "{action}");
        Replays = Meter.CreateCounter<long>("mule.actions.replays", unit: "{replay}");
        Active = Meter.CreateUpDownCounter<long>("mule.actions.active", unit: "{action}");
        Duration = Meter.CreateHistogram<double>("mule.action.duration", unit: "ms");
        QueueDelay = Meter.CreateHistogram<double>("mule.action.queue_delay", unit: "ms");
    }

    public MuleOpenTelemetryOptions Options { get; }
    public ActivitySource Activities { get; }
    public Meter Meter { get; }
    public Counter<long> Enqueued { get; }
    public Counter<long> Attempts { get; }
    public Counter<long> AttemptFailures { get; }
    public Counter<long> Retries { get; }
    public Counter<long> Completed { get; }
    public Counter<long> Failed { get; }
    public Counter<long> Cancelled { get; }
    public Counter<long> Replays { get; }
    public UpDownCounter<long> Active { get; }
    public Histogram<double> Duration { get; }
    public Histogram<double> QueueDelay { get; }

    public void Dispose()
    {
        Activities.Dispose();
        Meter.Dispose();
    }
}
