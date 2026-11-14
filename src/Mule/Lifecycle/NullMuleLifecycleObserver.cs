namespace Mule.Lifecycle;

internal sealed class NullMuleLifecycleObserver : IMuleLifecycleObserver
{
    public ValueTask OnEventAsync(MuleLifecycleEvent lifecycleEvent, CancellationToken cancellationToken = default)
        => ValueTask.CompletedTask;
}
