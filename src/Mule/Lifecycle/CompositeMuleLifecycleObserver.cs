namespace Mule.Lifecycle;

internal sealed class CompositeMuleLifecycleObserver : IMuleLifecycleObserver
{
    private readonly IReadOnlyCollection<IMuleLifecycleSubscriber> _subscribers;

    public CompositeMuleLifecycleObserver(IEnumerable<IMuleLifecycleSubscriber> subscribers)
        => _subscribers = subscribers?.ToArray() ?? Array.Empty<IMuleLifecycleSubscriber>();

    public async ValueTask OnEventAsync(
        MuleLifecycleEvent lifecycleEvent,
        CancellationToken cancellationToken = default)
    {
        foreach (var subscriber in _subscribers)
            await subscriber.OnEventAsync(lifecycleEvent, cancellationToken);
    }
}
