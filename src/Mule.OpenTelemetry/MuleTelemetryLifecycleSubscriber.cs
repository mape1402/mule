namespace Mule.OpenTelemetry;

using Mule.Lifecycle;

internal sealed class MuleTelemetryLifecycleSubscriber : IMuleLifecycleSubscriber
{
    private readonly MuleTelemetryInstrumentation _telemetry;

    public MuleTelemetryLifecycleSubscriber(MuleTelemetryInstrumentation telemetry)
        => _telemetry = telemetry ?? throw new ArgumentNullException(nameof(telemetry));

    public ValueTask OnEventAsync(
        MuleLifecycleEvent lifecycleEvent,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(lifecycleEvent);
        cancellationToken.ThrowIfCancellationRequested();
        var tags = MuleTelemetryTags.For(lifecycleEvent);
        switch (lifecycleEvent.Kind)
        {
            case MuleLifecycleEventKind.ActionCreated:
                _telemetry.Enqueued.Add(1, tags);
                break;
            case MuleLifecycleEventKind.AttemptFailed:
                _telemetry.AttemptFailures.Add(1, tags);
                break;
            case MuleLifecycleEventKind.RetryScheduled:
                _telemetry.Retries.Add(1, tags);
                break;
            case MuleLifecycleEventKind.ActionCompleted:
                _telemetry.Completed.Add(1, tags);
                break;
            case MuleLifecycleEventKind.RetriesExhausted:
                _telemetry.Failed.Add(1, tags);
                break;
            case MuleLifecycleEventKind.ActionCancelled:
                _telemetry.Cancelled.Add(1, tags);
                break;
            case MuleLifecycleEventKind.ReplayRequested:
            case MuleLifecycleEventKind.ReplayAccepted:
            case MuleLifecycleEventKind.ReplayRejected:
            case MuleLifecycleEventKind.ReplayCompleted:
            case MuleLifecycleEventKind.ReplayFailed:
                tags.Add("mule.replay.event", lifecycleEvent.Kind.ToString());
                _telemetry.Replays.Add(1, tags);
                break;
        }
        return ValueTask.CompletedTask;
    }
}
