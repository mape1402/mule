namespace Mule.ControlPlane.Agent.EntityFrameworkCore;

using Microsoft.Extensions.Options;
using Mule.Lifecycle;

internal sealed class PersistedControlPlaneLifecycleObserver : IMuleLifecycleSubscriber
{
    private static readonly HashSet<MuleLifecycleEventKind> InterceptedEvents =
    [
        MuleLifecycleEventKind.ActionCreated,
        MuleLifecycleEventKind.ExecutionStarted,
        MuleLifecycleEventKind.AttemptStarted,
        MuleLifecycleEventKind.AttemptFailed,
        MuleLifecycleEventKind.RetryScheduled,
        MuleLifecycleEventKind.ActionCompleted,
        MuleLifecycleEventKind.RetriesExhausted,
        MuleLifecycleEventKind.ActionCancelled,
        MuleLifecycleEventKind.ReplayAccepted
    ];

    private readonly ControlPlaneAgentLifecycleObserver _fallback;

    public PersistedControlPlaneLifecycleObserver(
        IControlPlaneJournal journal,
        ControlPlaneJournalSignal signal,
        IOptions<MuleControlPlaneAgentOptions> options)
        => _fallback = new ControlPlaneAgentLifecycleObserver(journal, signal, options);

    public ValueTask OnEventAsync(MuleLifecycleEvent lifecycleEvent, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(lifecycleEvent);
        return InterceptedEvents.Contains(lifecycleEvent.Kind)
            ? ValueTask.CompletedTask
            : _fallback.OnEventAsync(lifecycleEvent, cancellationToken);
    }
}
