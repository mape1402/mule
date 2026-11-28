namespace Mule.ExecutionPlans.ControlPlane;

using System.Text.Json;

internal sealed class MuleExecutionPlansControlPlaneProjection :
    IControlPlaneEventProjector,
    IMuleExecutionPlansControlPlaneQueryService
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private readonly object _gate = new();
    private readonly Dictionary<string, Projection> _plans = new(StringComparer.Ordinal);

    public bool CanProject(ContractType eventType)
        => eventType == MuleExecutionPlansControlPlaneContracts.PlanChanged
           || eventType == MuleExecutionPlansControlPlaneContracts.StepChanged;

    public ValueTask ProjectAsync(
        ControlPlaneEventEnvelope envelope,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        cancellationToken.ThrowIfCancellationRequested();
        if (!CanProject(envelope.PayloadType)) return ValueTask.CompletedTask;
        lock (_gate)
        {
            if (envelope.PayloadType == MuleExecutionPlansControlPlaneContracts.PlanChanged)
            {
                var payload = JsonSerializer.Deserialize<MuleExecutionPlanChangedEvent>(envelope.Payload, Json)
                    ?? throw new InvalidOperationException("The Mule execution plan payload is invalid.");
                var projection = GetOrAdd(envelope.Agent, payload.PlanId);
                projection.ApplyEnvelope(envelope);
                projection.ApplyPlan(envelope.Sequence, payload);
            }
            else
            {
                var payload = JsonSerializer.Deserialize<MuleExecutionPlanStepChangedEvent>(envelope.Payload, Json)
                    ?? throw new InvalidOperationException("The Mule execution plan step payload is invalid.");
                var projection = GetOrAdd(envelope.Agent, payload.PlanId);
                projection.ApplyEnvelope(envelope);
                projection.ApplyStep(envelope.Sequence, payload);
            }
        }
        return ValueTask.CompletedTask;
    }

    public ValueTask<IReadOnlyCollection<MuleExecutionPlanSummary>> GetPlansAsync(
        DateTimeOffset sinceUtc,
        string search = null,
        MuleExecutionPlanStatus? status = null,
        TenantKey? tenant = null,
        ResourceKey? resource = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Projection[] snapshot;
        lock (_gate) snapshot = _plans.Values.Select(x => x.Clone()).ToArray();
        var result = snapshot
            .Where(x => x.UpdatedOnUtc >= sinceUtc
                        && (!status.HasValue || x.Status == status.Value)
                        && MatchesTenant(x.Tenant, tenant)
                        && MatchesResource(x.Resource, resource)
                        && (string.IsNullOrWhiteSpace(search)
                            || Contains(x.PlanId.ToString(), search)
                            || Contains(x.PlanKey, search)
                            || Contains(x.ServiceId.Value, search)
                            || Contains(x.InstanceId.Value, search)
                            || Contains(x.CorrelationId, search)
                            || Contains(x.Tenant?.Value, search)
                            || Contains(x.Resource?.Value, search)
                            || Contains(x.Error, search)
                            || x.Steps.Values.Any(step =>
                                Contains(step.StepKey, search)
                                || Contains(step.ActionKey.Value, search)
                                || Contains(step.ActionId?.ToString(), search)
                                || Contains(step.Error, search))))
            .OrderByDescending(x => x.UpdatedOnUtc)
            .Select(x => x.ToSummary())
            .ToArray();
        return ValueTask.FromResult<IReadOnlyCollection<MuleExecutionPlanSummary>>(result);
    }

    public ValueTask<MuleExecutionPlanDetails> GetPlanAsync(
        Ulid planId,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Projection projection;
        lock (_gate) projection = _plans.Values.FirstOrDefault(x => x.PlanId == planId)?.Clone();
        return ValueTask.FromResult(projection == null ? null : new MuleExecutionPlanDetails
        {
            Plan = projection.ToSummary(),
            Steps = projection.Steps.Values
                .OrderBy(x => projection.StepInitialSequences[x.StepId])
                .ThenBy(x => x.StepKey, StringComparer.Ordinal)
                .ToArray()
        });
    }

    private Projection GetOrAdd(ControlPlaneAgentIdentity agent, Ulid planId)
    {
        var key = $"{agent.ServiceId.Value}\u001f{agent.Environment.Value}\u001f{planId}";
        if (_plans.TryGetValue(key, out var projection)) return projection;
        projection = new Projection(agent.ServiceId, agent.Environment, planId);
        _plans[key] = projection;
        return projection;
    }

    private static bool Contains(string value, string search)
        => value?.Contains(search, StringComparison.OrdinalIgnoreCase) == true;

    private static bool MatchesTenant(TenantKey? value, TenantKey? filter)
        => !filter.HasValue || value.HasValue && value.Value == filter.Value;

    private static bool MatchesResource(ResourceKey? value, ResourceKey? filter)
        => !filter.HasValue || value.HasValue && value.Value == filter.Value;

    private sealed class Projection
    {
        public Projection(ServiceId serviceId, EnvironmentId environment, Ulid planId)
        {
            ServiceId = serviceId;
            Environment = environment;
            PlanId = planId;
        }

        public ServiceId ServiceId { get; }
        public EnvironmentId Environment { get; }
        public InstanceId InstanceId { get; private set; }
        public Ulid PlanId { get; }
        public string PlanKey { get; private set; }
        public MuleExecutionPlanStatus Status { get; private set; }
        public string CorrelationId { get; private set; }
        public TenantKey? Tenant { get; private set; }
        public ResourceKey? Resource { get; private set; }
        public string Error { get; private set; }
        public long PlanSequence { get; private set; }
        public DateTimeOffset UpdatedOnUtc { get; private set; }
        public Dictionary<Ulid, MuleExecutionPlanStepSummary> Steps { get; } = [];
        private Dictionary<Ulid, long> StepSequences { get; } = [];
        public Dictionary<Ulid, long> StepInitialSequences { get; } = [];

        public void ApplyEnvelope(ControlPlaneEventEnvelope envelope)
        {
            InstanceId = envelope.Agent.InstanceId;
            CorrelationId ??= envelope.CorrelationId;
            Tenant = ReadTenant(envelope.Metadata) ?? Tenant;
            Resource = ReadResource(envelope.Metadata) ?? Resource;
            if (envelope.OccurredOnUtc > UpdatedOnUtc) UpdatedOnUtc = envelope.OccurredOnUtc;
        }

        public void ApplyPlan(long sequence, MuleExecutionPlanChangedEvent value)
        {
            if (sequence < PlanSequence) return;
            PlanSequence = sequence;
            PlanKey = value.PlanKey;
            Status = value.Status;
            CorrelationId = value.CorrelationId ?? CorrelationId;
            Tenant = ParseTenant(value.Tenant) ?? Tenant;
            Resource = ParseResource(value.Resource) ?? Resource;
            Error = value.Error;
            if (value.UpdatedOnUtc > UpdatedOnUtc) UpdatedOnUtc = value.UpdatedOnUtc;
        }

        public void ApplyStep(long sequence, MuleExecutionPlanStepChangedEvent value)
        {
            if (StepSequences.TryGetValue(value.StepId, out var previous) && sequence < previous) return;
            if (!StepInitialSequences.ContainsKey(value.StepId)) StepInitialSequences[value.StepId] = sequence;
            StepSequences[value.StepId] = sequence;
            Steps[value.StepId] = new MuleExecutionPlanStepSummary
            {
                StepId = value.StepId,
                StepKey = value.StepKey,
                ActionKey = ActionKey.From(value.ActionKey),
                ActionId = value.ActionId,
                Lane = value.Lane,
                Status = value.Status,
                DependsOn = value.DependsOn.ToArray(),
                Error = value.Error,
                UpdatedOnUtc = value.UpdatedOnUtc
            };
            if (value.UpdatedOnUtc > UpdatedOnUtc) UpdatedOnUtc = value.UpdatedOnUtc;
        }

        public MuleExecutionPlanSummary ToSummary() => new()
        {
            ServiceId = ServiceId,
            Environment = Environment,
            InstanceId = InstanceId,
            PlanId = PlanId,
            PlanKey = PlanKey,
            Status = Status,
            CorrelationId = CorrelationId,
            Tenant = Tenant,
            Resource = Resource,
            Error = Error,
            TotalSteps = Steps.Count,
            CompletedSteps = Steps.Values.Count(x => x.Status == MuleExecutionPlanStepStatus.Completed),
            FailedSteps = Steps.Values.Count(x => x.Status is MuleExecutionPlanStepStatus.Failed
                or MuleExecutionPlanStepStatus.Cancelled or MuleExecutionPlanStepStatus.Skipped),
            ActiveSteps = Steps.Values.Count(x => x.Status is MuleExecutionPlanStepStatus.Dispatching
                or MuleExecutionPlanStepStatus.Enqueued),
            UpdatedOnUtc = UpdatedOnUtc
        };

        public Projection Clone()
        {
            var clone = new Projection(ServiceId, Environment, PlanId)
            {
                InstanceId = InstanceId,
                PlanKey = PlanKey,
                Status = Status,
                CorrelationId = CorrelationId,
                Tenant = Tenant,
                Resource = Resource,
                Error = Error,
                PlanSequence = PlanSequence,
                UpdatedOnUtc = UpdatedOnUtc
            };
            foreach (var step in Steps) clone.Steps.Add(step.Key, step.Value);
            foreach (var sequence in StepSequences) clone.StepSequences.Add(sequence.Key, sequence.Value);
            foreach (var sequence in StepInitialSequences) clone.StepInitialSequences.Add(sequence.Key, sequence.Value);
            return clone;
        }

        private static TenantKey? ReadTenant(IReadOnlyDictionary<string, string> metadata)
            => metadata != null && metadata.TryGetValue(MuleMetadata.Tenant, out var value)
                ? ParseTenant(value) : null;

        private static ResourceKey? ReadResource(IReadOnlyDictionary<string, string> metadata)
            => metadata != null && metadata.TryGetValue(MuleMetadata.Resource, out var value)
                ? ParseResource(value) : null;

        private static TenantKey? ParseTenant(string value)
            => string.IsNullOrWhiteSpace(value) ? null : TenantKey.From(value);

        private static ResourceKey? ParseResource(string value)
            => string.IsNullOrWhiteSpace(value) ? null : ResourceKey.From(value);
    }
}
