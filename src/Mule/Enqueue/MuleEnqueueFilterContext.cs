namespace Mule.Enqueue;

public sealed class MuleEnqueueFilterContext
{
    public MuleEnqueueFilterContext(ActionKey actionKey, object payload, EnqueueOptions options)
    {
        ActionKey = actionKey;
        Payload = payload ?? throw new ArgumentNullException(nameof(payload));
        Options = options ?? throw new ArgumentNullException(nameof(options));
    }

    public ActionKey ActionKey { get; }

    public object Payload { get; }

    public EnqueueOptions Options { get; }
}
