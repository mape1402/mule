namespace Mule.ControlPlane.Agent.EntityFrameworkCore;

using Mule.Lifecycle;

internal sealed class PersistedControlPlaneLifecycleObserver : IMuleLifecycleSubscriber
{
    public ValueTask OnEventAsync(MuleLifecycleEvent lifecycleEvent, CancellationToken cancellationToken = default)
        => ValueTask.CompletedTask;
}
