namespace Mule.ControlPlane.Server;

internal sealed class ControlPlaneIngestion : IControlPlaneIngestion
{
    private readonly IControlPlaneServerStore _store;
    private readonly IControlPlanePayloadSanitizer _sanitizer;
    private readonly IControlPlaneChangePublisher _changes;
    private readonly IReadOnlyCollection<IControlPlaneEventProjector> _projectors;

    public ControlPlaneIngestion(
        IControlPlaneServerStore store,
        IControlPlanePayloadSanitizer sanitizer,
        IControlPlaneChangePublisher changes,
        IEnumerable<IControlPlaneEventProjector> projectors = null)
    {
        _store = store ?? throw new ArgumentNullException(nameof(store));
        _sanitizer = sanitizer ?? throw new ArgumentNullException(nameof(sanitizer));
        _changes = changes ?? throw new ArgumentNullException(nameof(changes));
        _projectors = projectors?.ToArray() ?? Array.Empty<IControlPlaneEventProjector>();
    }

    public async ValueTask<ControlPlaneEventAck> IngestAsync(
        ControlPlaneAgentIdentity agent,
        IReadOnlyCollection<ControlPlaneEventEnvelope> events,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(agent);
        ArgumentNullException.ThrowIfNull(events);
        if (events.Count == 0)
            return new ControlPlaneEventAck();

        var sanitized = new List<ControlPlaneEventEnvelope>(events.Count);
        var rejected = new List<Ulid>();
        foreach (var envelope in events)
        {
            if (!IsValid(envelope, agent))
            {
                if (envelope != null)
                    rejected.Add(envelope.EventId);
                continue;
            }

            var payload = await _sanitizer.SanitizeAsync(
                envelope.PayloadType,
                envelope.Payload,
                cancellationToken);
            sanitized.Add(envelope with { Payload = payload });
        }

        var ack = sanitized.Count == 0
            ? new ControlPlaneEventAck()
            : await _store.IngestAsync(agent, sanitized, cancellationToken);

        foreach (var envelope in sanitized)
        {
            foreach (var projector in _projectors.Where(x => x.CanProject(envelope.PayloadType)))
                await projector.ProjectAsync(envelope, cancellationToken);
        }

        foreach (var group in sanitized.GroupBy(x => (x.Agent.ServiceId, x.Agent.Environment)))
        {
            await _changes.PublishAsync(
                new ControlPlaneChange("actions", group.Key.ServiceId, group.Key.Environment),
                cancellationToken);
            await _changes.PublishAsync(
                new ControlPlaneChange("dashboard", group.Key.ServiceId, group.Key.Environment),
                cancellationToken);
            if (group.Any(x => _projectors.Any(projector => projector.CanProject(x.PayloadType))))
                await _changes.PublishAsync(
                    new ControlPlaneChange("scheduling", group.Key.ServiceId, group.Key.Environment),
                    cancellationToken);
        }

        return ack with { RejectedEventIds = ack.RejectedEventIds.Concat(rejected).Distinct().ToArray() };
    }

    public async ValueTask RecordHeartbeatAsync(
        ControlPlaneHeartbeat heartbeat,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(heartbeat);
        await _store.RecordHeartbeatAsync(heartbeat, cancellationToken);
        await _changes.PublishAsync(
            new ControlPlaneChange("instances", heartbeat.Agent.ServiceId, heartbeat.Agent.Environment),
            cancellationToken);
    }

    public async ValueTask RecordCommandResultAsync(
        ControlPlaneCommandResult result,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(result);
        await _store.RecordCommandResultAsync(result, cancellationToken);
        await _changes.PublishAsync(
            new ControlPlaneChange("commands", result.Agent.ServiceId, result.Agent.Environment),
            cancellationToken);
    }

    private static bool IsValid(ControlPlaneEventEnvelope envelope, ControlPlaneAgentIdentity agent)
        => envelope != null
           && envelope.EventId != Ulid.Empty
           && envelope.ContractVersion == ControlPlaneEventEnvelope.CurrentContractVersion
           && envelope.Sequence > 0
           && envelope.OccurredOnUtc != default
           && IsSameAgent(envelope.Agent, agent);

    private static bool IsSameAgent(ControlPlaneAgentIdentity left, ControlPlaneAgentIdentity right)
        => left != null
           && right != null
           && left.ServiceId == right.ServiceId
           && left.Environment == right.Environment
           && left.InstanceId == right.InstanceId
           && string.Equals(left.ApplicationVersion, right.ApplicationVersion, StringComparison.Ordinal)
           && left.Capabilities.OrderBy(x => x, StringComparer.Ordinal)
               .SequenceEqual(right.Capabilities.OrderBy(x => x, StringComparer.Ordinal), StringComparer.Ordinal);
}
