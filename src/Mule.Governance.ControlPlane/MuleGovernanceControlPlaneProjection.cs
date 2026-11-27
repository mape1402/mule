namespace Mule.Governance.ControlPlane;

using System.Text.Json;
using Microsoft.Extensions.Options;

internal sealed class MuleGovernanceControlPlaneProjection :
    IControlPlaneEventProjector,
    IMuleGovernanceControlPlaneQueryService
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private readonly object _gate = new();
    private readonly Dictionary<string, ProjectionEntry> _agents = new(StringComparer.Ordinal);
    private readonly List<MuleGovernanceEventSummary> _events = new();
    private readonly int _maximumRecentEvents;
    private readonly TimeProvider _timeProvider;

    public MuleGovernanceControlPlaneProjection(
        IOptions<MuleGovernanceControlPlaneOptions> options,
        TimeProvider timeProvider)
    {
        _maximumRecentEvents = Math.Max(1, options?.Value.MaximumRecentEvents ?? 1_000);
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
    }

    public bool CanProject(ContractType eventType)
        => eventType == MuleGovernanceControlPlaneContracts.Snapshot
           || eventType == MuleGovernanceControlPlaneContracts.Throttled
           || eventType == MuleGovernanceControlPlaneContracts.CircuitOpened;

    public ValueTask ProjectAsync(
        ControlPlaneEventEnvelope envelope,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (envelope.PayloadType == MuleGovernanceControlPlaneContracts.Snapshot)
            {
                var payload = Deserialize<MuleGovernanceSnapshotPayload>(envelope);
                var key = AgentKey(envelope.Agent);
                if (!_agents.TryGetValue(key, out var current) || current.Sequence <= envelope.Sequence)
                {
                    _agents[key] = new ProjectionEntry(
                        envelope.Sequence,
                        new MuleGovernanceAgentSnapshot(
                            envelope.Agent.ServiceId,
                            envelope.Agent.Environment,
                            envelope.Agent.InstanceId,
                            payload.Policies,
                            payload.CapturedOnUtc));
                }
            }
            else
            {
                var payload = Deserialize<MuleGovernanceEventPayload>(envelope);
                _events.Add(new MuleGovernanceEventSummary(
                    envelope.Agent.ServiceId,
                    envelope.Agent.Environment,
                    envelope.Agent.InstanceId,
                    envelope.PayloadType,
                    payload,
                    envelope.OccurredOnUtc));
                if (_events.Count > _maximumRecentEvents)
                    _events.RemoveRange(0, _events.Count - _maximumRecentEvents);
            }
        }
        return ValueTask.CompletedTask;
    }

    public ValueTask<MuleGovernanceDashboardSnapshot> GetDashboardAsync(
        ServiceId? serviceId = null,
        EnvironmentId? environment = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        MuleGovernanceAgentSnapshot[] agents;
        MuleGovernanceEventSummary[] events;
        lock (_gate)
        {
            agents = _agents.Values.Select(x => x.Value).Where(x => Match(x.ServiceId, x.Environment, serviceId, environment)).ToArray();
            events = _events.Where(x => Match(x.ServiceId, x.Environment, serviceId, environment)).OrderByDescending(x => x.OccurredOnUtc).ToArray();
        }
        var policies = agents.SelectMany(x => x.Policies).ToArray();
        var now = _timeProvider.GetUtcNow();
        return ValueTask.FromResult(new MuleGovernanceDashboardSnapshot(
            policies.Length,
            policies.Sum(x => x.Active),
            policies.Count(x => x.Paused),
            policies.Count(x => x.CircuitOpenUntilUtc > now),
            policies.Sum(x => x.Admitted),
            policies.Sum(x => x.Throttled),
            policies.Sum(x => x.RejectedByCircuit),
            agents,
            events));
    }

    private static T Deserialize<T>(ControlPlaneEventEnvelope envelope)
        => JsonSerializer.Deserialize<T>(envelope.Payload, Json)
           ?? throw new InvalidOperationException($"The governance payload '{envelope.PayloadType}' is invalid.");

    private static bool Match(
        ServiceId service,
        EnvironmentId environment,
        ServiceId? requestedService,
        EnvironmentId? requestedEnvironment)
        => (requestedService == null || service == requestedService.Value)
           && (requestedEnvironment == null || environment == requestedEnvironment.Value);

    private static string AgentKey(ControlPlaneAgentIdentity value)
        => $"{value.ServiceId.Value}\u001f{value.Environment.Value}\u001f{value.InstanceId.Value}";

    private sealed record ProjectionEntry(long Sequence, MuleGovernanceAgentSnapshot Value);
}
