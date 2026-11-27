namespace Mule.Governance.ControlPlane;

using System.Text.Json;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Agent;

internal sealed class MuleGovernanceControlPlaneObserver : IMuleGovernanceObserver
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private readonly IControlPlaneJournal _journal;
    private readonly ControlPlaneJournalSignal _signal;
    private readonly ControlPlaneAgentIdentity _identity;
    private readonly TimeProvider _timeProvider;

    public MuleGovernanceControlPlaneObserver(
        IControlPlaneJournal journal,
        ControlPlaneJournalSignal signal,
        IOptions<MuleControlPlaneAgentOptions> options,
        TimeProvider timeProvider)
    {
        _journal = journal ?? throw new ArgumentNullException(nameof(journal));
        _signal = signal ?? throw new ArgumentNullException(nameof(signal));
        _identity = options?.Value.Identity ?? throw new InvalidOperationException("A Control Plane agent identity is required.");
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
    }

    public ValueTask OnThrottledAsync(
        DurableAction action,
        MuleGovernancePolicyKey policyKey,
        string reason,
        DateTimeOffset retryOnUtc,
        CancellationToken cancellationToken = default)
        => AppendAsync(
            MuleGovernanceControlPlaneContracts.Throttled,
            action,
            policyKey,
            reason,
            retryOnUtc,
            cancellationToken);

    public ValueTask OnCircuitOpenedAsync(
        DurableAction action,
        MuleGovernancePolicyKey policyKey,
        DateTimeOffset openUntilUtc,
        CancellationToken cancellationToken = default)
        => AppendAsync(
            MuleGovernanceControlPlaneContracts.CircuitOpened,
            action,
            policyKey,
            "circuit-open",
            openUntilUtc,
            cancellationToken);

    private async ValueTask AppendAsync(
        ContractType type,
        DurableAction action,
        MuleGovernancePolicyKey policyKey,
        string reason,
        DateTimeOffset untilUtc,
        CancellationToken cancellationToken)
    {
        var payload = new MuleGovernanceEventPayload(
            action.Id.ToString(),
            action.Key.Value,
            action.Lane,
            action.Tenant?.Value,
            action.Resource?.Value,
            policyKey.Value,
            reason,
            untilUtc);
        await _journal.AppendAsync(new ControlPlaneEventEnvelope
        {
            EventId = Ulid.NewUlid(),
            Agent = _identity,
            Kind = ControlPlaneEventKind.Extension,
            PayloadType = type,
            Payload = JsonSerializer.SerializeToUtf8Bytes(payload, Json),
            OccurredOnUtc = _timeProvider.GetUtcNow(),
            ActionId = action.Id,
            ActionKey = action.Key,
            Lane = action.Lane,
            CorrelationId = action.CorrelationId,
            Metadata = DeserializeMetadata(action.Metadata)
        }, cancellationToken);
        _signal.Pulse();
    }

    private static IReadOnlyDictionary<string, string> DeserializeMetadata(string value)
    {
        if (string.IsNullOrWhiteSpace(value)) return new Dictionary<string, string>();
        try
        {
            return JsonSerializer.Deserialize<Dictionary<string, string>>(value, Json)
                   ?? new Dictionary<string, string>();
        }
        catch (JsonException)
        {
            return new Dictionary<string, string>();
        }
    }
}
