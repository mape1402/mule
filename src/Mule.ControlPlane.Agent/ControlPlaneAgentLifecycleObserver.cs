namespace Mule.ControlPlane.Agent;

using System.Text.Json;
using Microsoft.Extensions.Options;
using Mule.Lifecycle;

internal sealed class ControlPlaneAgentLifecycleObserver : IMuleLifecycleSubscriber
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private readonly IControlPlaneJournal _journal;
    private readonly ControlPlaneJournalSignal _signal;
    private readonly ControlPlaneAgentIdentity _identity;

    public ControlPlaneAgentLifecycleObserver(
        IControlPlaneJournal journal,
        ControlPlaneJournalSignal signal,
        IOptions<MuleControlPlaneAgentOptions> options)
    {
        _journal = journal ?? throw new ArgumentNullException(nameof(journal));
        _signal = signal ?? throw new ArgumentNullException(nameof(signal));
        _identity = options?.Value.Identity ?? throw new InvalidOperationException("A Control Plane agent identity is required.");
    }

    public async ValueTask OnEventAsync(MuleLifecycleEvent lifecycleEvent, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(lifecycleEvent);
        var payload = lifecycleEvent.Payload == null
            ? Array.Empty<byte>()
            : JsonSerializer.SerializeToUtf8Bytes(lifecycleEvent.Payload, lifecycleEvent.Payload.GetType(), Json);
        await _journal.AppendAsync(new ControlPlaneEventEnvelope
        {
            EventId = Ulid.NewUlid(),
            Agent = _identity,
            Kind = (ControlPlaneEventKind)(int)lifecycleEvent.Kind,
            PayloadType = ContractType.From($"mule.{lifecycleEvent.Kind.ToString().ToLowerInvariant()}.v1"),
            Payload = payload,
            OccurredOnUtc = lifecycleEvent.OccurredOnUtc,
            ActionId = lifecycleEvent.ActionId,
            ActionKey = lifecycleEvent.ActionKey,
            Lane = lifecycleEvent.Lane,
            CorrelationId = lifecycleEvent.CorrelationId,
            Metadata = lifecycleEvent.Metadata
        }, cancellationToken);
        _signal.Pulse();
    }
}
