namespace Mule.Scheduling.ControlPlane;

using System.Text.Json;

internal sealed class MuleSchedulingControlPlaneProjection :
    IControlPlaneEventProjector,
    IMuleSchedulingControlPlaneQueryService
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private readonly object _gate = new();
    private readonly Dictionary<string, ProjectionEntry<MuleSchedulingScheduleSummary>> _schedules = new(StringComparer.Ordinal);
    private readonly Dictionary<string, long> _scheduleVersions = new(StringComparer.Ordinal);
    private readonly Dictionary<string, ProjectionEntry<MuleSchedulingOccurrenceSummary>> _occurrences = new(StringComparer.Ordinal);

    public bool CanProject(ContractType eventType)
        => eventType == MuleSchedulingControlPlaneContracts.ScheduleChanged
           || eventType == MuleSchedulingControlPlaneContracts.ScheduleDeleted
           || eventType == MuleSchedulingControlPlaneContracts.OccurrenceChanged;

    public ValueTask ProjectAsync(ControlPlaneEventEnvelope envelope, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        cancellationToken.ThrowIfCancellationRequested();
        if (envelope.PayloadType == MuleSchedulingControlPlaneContracts.ScheduleChanged)
        {
            var payload = JsonSerializer.Deserialize<MuleSchedulingSchedulePayload>(envelope.Payload, Json)
                ?? throw new InvalidOperationException("The scheduling schedule payload is invalid.");
            lock (_gate)
            {
                var versionKey = Key(envelope.Agent, payload.Name);
                if (_scheduleVersions.TryGetValue(versionKey, out var version) && version > envelope.Sequence)
                    return ValueTask.CompletedTask;
                _scheduleVersions[versionKey] = envelope.Sequence;
                var key = Key(envelope.Agent, payload.Id);
                if (!_schedules.TryGetValue(key, out var current) || current.Sequence <= envelope.Sequence)
                    _schedules[key] = new(envelope.Sequence, new(
                        envelope.Agent.ServiceId, envelope.Agent.Environment, envelope.Agent.InstanceId, payload));
            }
        }
        else if (envelope.PayloadType == MuleSchedulingControlPlaneContracts.ScheduleDeleted)
        {
            var name = JsonSerializer.Deserialize<MuleSchedulingScheduleCommand>(envelope.Payload, Json)
                ?? throw new InvalidOperationException("The scheduling delete payload is invalid.");
            lock (_gate)
            {
                var versionKey = Key(envelope.Agent, name.Name);
                if (_scheduleVersions.TryGetValue(versionKey, out var version) && version > envelope.Sequence)
                    return ValueTask.CompletedTask;
                _scheduleVersions[versionKey] = envelope.Sequence;
                foreach (var key in _schedules
                    .Where(x => x.Value.Sequence <= envelope.Sequence
                                && SameAgent(x.Value.Value, envelope.Agent)
                                && x.Value.Value.Schedule.Name == name.Name)
                    .Select(x => x.Key)
                    .ToArray())
                    _schedules.Remove(key);
            }
        }
        else if (envelope.PayloadType == MuleSchedulingControlPlaneContracts.OccurrenceChanged)
        {
            var payload = JsonSerializer.Deserialize<MuleSchedulingOccurrencePayload>(envelope.Payload, Json)
                ?? throw new InvalidOperationException("The scheduling occurrence payload is invalid.");
            lock (_gate)
            {
                var key = Key(envelope.Agent, payload.Id);
                if (!_occurrences.TryGetValue(key, out var current) || current.Sequence <= envelope.Sequence)
                    _occurrences[key] = new(envelope.Sequence, new(
                        envelope.Agent.ServiceId, envelope.Agent.Environment, envelope.Agent.InstanceId, payload));
            }
        }
        return ValueTask.CompletedTask;
    }

    public ValueTask<IReadOnlyCollection<MuleSchedulingScheduleSummary>> GetSchedulesAsync(
        ServiceId? serviceId = null,
        EnvironmentId? environment = null,
        string search = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        MuleSchedulingScheduleSummary[] snapshot;
        lock (_gate) snapshot = _schedules.Values.Select(x => x.Value).ToArray();
        var values = snapshot
            .Where(x => Match(x.ServiceId, x.Environment, serviceId, environment)
                        && (string.IsNullOrWhiteSpace(search)
                            || Contains(x.Schedule.Name, search)
                            || Contains(x.Schedule.TaskKey, search)
                            || Contains(x.Schedule.Lane, search)))
            .OrderBy(x => x.Schedule.Name, StringComparer.OrdinalIgnoreCase)
            .ToArray();
        return ValueTask.FromResult<IReadOnlyCollection<MuleSchedulingScheduleSummary>>(values);
    }

    public ValueTask<IReadOnlyCollection<MuleSchedulingOccurrenceSummary>> GetOccurrencesAsync(
        DateTimeOffset sinceUtc,
        ServiceId? serviceId = null,
        EnvironmentId? environment = null,
        string search = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        MuleSchedulingOccurrenceSummary[] snapshot;
        lock (_gate) snapshot = _occurrences.Values.Select(x => x.Value).ToArray();
        var values = snapshot
            .Where(x => x.Occurrence.CreatedOnUtc >= sinceUtc
                        && Match(x.ServiceId, x.Environment, serviceId, environment)
                        && (string.IsNullOrWhiteSpace(search)
                            || Contains(x.Occurrence.Name, search)
                            || Contains(x.Occurrence.TaskKey, search)
                            || Contains(x.Occurrence.ActionId, search)
                            || Contains(x.Occurrence.CorrelationId, search)))
            .OrderByDescending(x => x.Occurrence.CreatedOnUtc)
            .ToArray();
        return ValueTask.FromResult<IReadOnlyCollection<MuleSchedulingOccurrenceSummary>>(values);
    }

    public ValueTask<MuleSchedulingDashboardSnapshot> GetDashboardAsync(
        DateTimeOffset sinceUtc,
        ServiceId? serviceId = null,
        EnvironmentId? environment = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        MuleSchedulingScheduleSummary[] scheduleSnapshot;
        MuleSchedulingOccurrenceSummary[] occurrenceSnapshot;
        lock (_gate)
        {
            scheduleSnapshot = _schedules.Values.Select(x => x.Value).ToArray();
            occurrenceSnapshot = _occurrences.Values.Select(x => x.Value).ToArray();
        }
        var schedules = scheduleSnapshot.Where(x => Match(x.ServiceId, x.Environment, serviceId, environment)).ToArray();
        var occurrences = occurrenceSnapshot.Where(x => x.Occurrence.CreatedOnUtc >= sinceUtc
            && Match(x.ServiceId, x.Environment, serviceId, environment)).Select(x => x.Occurrence).ToArray();
        return ValueTask.FromResult(new MuleSchedulingDashboardSnapshot(
            schedules.Count(x => x.Schedule.Status == MuleScheduleStatus.Active),
            schedules.Count(x => x.Schedule.Status == MuleScheduleStatus.Paused),
            occurrences.Count(x => x.Status is MuleTaskOccurrenceStatus.Pending or MuleTaskOccurrenceStatus.Claimed),
            occurrences.Count(x => x.Status is MuleTaskOccurrenceStatus.Enqueued or MuleTaskOccurrenceStatus.Running),
            occurrences.Count(x => x.Status is MuleTaskOccurrenceStatus.Failed or MuleTaskOccurrenceStatus.Faulted),
            occurrences.Count(x => x.Status == MuleTaskOccurrenceStatus.Completed)));
    }

    private static string Key(ControlPlaneAgentIdentity agent, string id)
        => $"{agent.ServiceId.Value}\u001f{agent.Environment.Value}\u001f{id}";

    private static bool SameAgent(MuleSchedulingScheduleSummary value, ControlPlaneAgentIdentity agent)
        => value.ServiceId == agent.ServiceId && value.Environment == agent.Environment;

    private static bool Match(ServiceId service, EnvironmentId environment, ServiceId? requestedService, EnvironmentId? requestedEnvironment)
        => (requestedService == null || service == requestedService.Value)
           && (requestedEnvironment == null || environment == requestedEnvironment.Value);

    private static bool Contains(string value, string search)
        => value?.Contains(search, StringComparison.OrdinalIgnoreCase) == true;

    private sealed record ProjectionEntry<T>(long Sequence, T Value);
}
