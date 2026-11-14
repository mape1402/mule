namespace Mule.Lifecycle;

public interface IMuleLifecycleObserver
{
    ValueTask OnEventAsync(MuleLifecycleEvent lifecycleEvent, CancellationToken cancellationToken = default);
}
