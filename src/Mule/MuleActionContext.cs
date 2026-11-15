namespace Mule;

using System.Diagnostics;

public class MuleActionContext
{
    public MuleActionContext(DurableAction action, IServiceProvider services)
    {
        Action = action ?? throw new ArgumentNullException(nameof(action));
        Services = services ?? throw new ArgumentNullException(nameof(services));
    }

    public DurableAction Action { get; }

    public IServiceProvider Services { get; }

    public ActionKey Key => Action.Key;

    public string Lane => Action.Lane;

    public Ulid Id => Action.Id;

    public string CorrelationId => Action.CorrelationId;

    public string DeduplicationKey => Action.DeduplicationKey;

    public ActivityContext? TraceContext => MuleTraceContext.Read(Metadata);

    public ActivityTraceId? TraceId => TraceContext?.TraceId;

    public IReadOnlyDictionary<string, string> Metadata
        => MuleTraceContext.Deserialize(Action.Metadata);
}

public sealed class MuleActionContext<TPayload> : MuleActionContext
{
    public MuleActionContext(DurableAction action, IServiceProvider services, TPayload payload)
        : base(action, services)
    {
        Payload = payload;
    }

    public TPayload Payload { get; }
}
