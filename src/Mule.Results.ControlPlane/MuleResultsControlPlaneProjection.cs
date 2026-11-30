namespace Mule.Results.ControlPlane;

using System.Text.Json;

internal sealed class MuleResultsControlPlaneProjection :
    IControlPlaneEventProjector,
    IMuleResultsControlPlaneQueryService
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private static readonly HashSet<ContractType> ActionStatusContracts =
    [
        Contract(ControlPlaneEventKind.ActionCreated),
        Contract(ControlPlaneEventKind.ExecutionStarted),
        Contract(ControlPlaneEventKind.AttemptStarted),
        Contract(ControlPlaneEventKind.AttemptFailed),
        Contract(ControlPlaneEventKind.RetryScheduled),
        Contract(ControlPlaneEventKind.ActionCompleted),
        Contract(ControlPlaneEventKind.RetriesExhausted),
        Contract(ControlPlaneEventKind.ActionCancelled),
        Contract(ControlPlaneEventKind.ReplayAccepted),
        Contract(ControlPlaneEventKind.ReplayCompleted),
        Contract(ControlPlaneEventKind.ReplayFailed)
    ];
    private readonly object _gate = new();
    private readonly Dictionary<string, Projection> _actions = new(StringComparer.Ordinal);

    public bool CanProject(ContractType eventType)
        => eventType == MuleResultsControlPlaneContracts.ActionProgress
           || eventType == MuleResultsControlPlaneContracts.ActionResult
           || ActionStatusContracts.Contains(eventType);

    public ValueTask ProjectAsync(ControlPlaneEventEnvelope envelope, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        cancellationToken.ThrowIfCancellationRequested();
        if (!CanProject(envelope.PayloadType)) return ValueTask.CompletedTask;
        lock (_gate)
        {
            var key = Key(envelope.Agent, envelope.ActionId);
            if (!_actions.TryGetValue(key, out var projection))
            {
                if (ActionStatusContracts.Contains(envelope.PayloadType))
                    return ValueTask.CompletedTask;
                projection = new Projection(envelope.Agent.ServiceId, envelope.Agent.Environment, envelope.ActionId);
                _actions[key] = projection;
            }
            projection.ApplyEnvelope(envelope);
            if (envelope.PayloadType == MuleResultsControlPlaneContracts.ActionProgress)
            {
                var payload = JsonSerializer.Deserialize<MuleActionProgressEvent>(envelope.Payload, Json)
                    ?? throw new InvalidOperationException("The Mule progress payload is invalid.");
                projection.ApplyProgress(envelope.Sequence, payload);
                projection.ApplyExecutionStatus(envelope.Sequence);
            }
            else if (envelope.PayloadType == MuleResultsControlPlaneContracts.ActionResult)
            {
                var payload = JsonSerializer.Deserialize<MuleActionResultEvent>(envelope.Payload, Json)
                    ?? throw new InvalidOperationException("The Mule result payload is invalid.");
                projection.ApplyResult(envelope.Sequence, payload);
                projection.ApplyExecutionStatus(envelope.Sequence);
            }
            else
                projection.ApplyStatus(envelope.Sequence, envelope.Kind);
        }
        return ValueTask.CompletedTask;
    }

    public ValueTask<IReadOnlyCollection<MuleResultActionSummary>> GetActionsAsync(
        DateTimeOffset sinceUtc,
        string search = null,
        TenantKey? tenant = null,
        ResourceKey? resource = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Projection[] snapshot;
        lock (_gate) snapshot = _actions.Values.Select(x => x.Clone()).ToArray();
        var result = snapshot
            .Where(x => x.UpdatedOnUtc >= sinceUtc
                        && MatchesTenant(x.Tenant, tenant)
                        && MatchesResource(x.Resource, resource)
                        && (string.IsNullOrWhiteSpace(search)
                            || Contains(x.ActionKey.Value, search)
                            || Contains(x.ActionId.ToString(), search)
                            || Contains(x.ServiceId.Value, search)
                            || Contains(x.InstanceId.Value, search)
                            || Contains(x.CorrelationId, search)
                            || Contains(x.Tenant?.Value, search)
                            || Contains(x.Resource?.Value, search)
                            || Contains(x.Progress.LastOrDefault()?.Value.Message, search)))
            .OrderByDescending(x => x.UpdatedOnUtc)
            .Select(x => x.ToSummary())
            .ToArray();
        return ValueTask.FromResult<IReadOnlyCollection<MuleResultActionSummary>>(result);
    }

    public ValueTask<MuleResultActionDetails> GetActionAsync(
        Ulid actionId,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Projection projection;
        lock (_gate)
            projection = _actions.Values.FirstOrDefault(x => x.ActionId == actionId)?.Clone();
        return ValueTask.FromResult(projection == null ? null : new MuleResultActionDetails
        {
            Action = projection.ToSummary(),
            Result = projection.Result,
            Progress = projection.Progress.Select(x => x.Value).ToArray()
        });
    }

    private static string Key(ControlPlaneAgentIdentity agent, Ulid actionId)
        => $"{agent.ServiceId.Value}\u001f{agent.Environment.Value}\u001f{actionId}";

    private static ContractType Contract(ControlPlaneEventKind kind)
        => ContractType.From($"mule.{kind.ToString().ToLowerInvariant()}.v1");

    private static bool Contains(string value, string search)
        => value?.Contains(search, StringComparison.OrdinalIgnoreCase) == true;

    private static bool MatchesTenant(TenantKey? value, TenantKey? filter)
        => !filter.HasValue || value.HasValue && value.Value == filter.Value;

    private static bool MatchesResource(ResourceKey? value, ResourceKey? filter)
        => !filter.HasValue || value.HasValue && value.Value == filter.Value;

    private sealed class Projection
    {
        public Projection(ServiceId serviceId, EnvironmentId environment, Ulid actionId)
        {
            ServiceId = serviceId;
            Environment = environment;
            ActionId = actionId;
        }

        public ServiceId ServiceId { get; }
        public EnvironmentId Environment { get; }
        public Ulid ActionId { get; }
        public InstanceId InstanceId { get; private set; }
        public ActionKey ActionKey { get; private set; }
        public string Lane { get; private set; }
        public string CorrelationId { get; private set; }
        public TenantKey? Tenant { get; private set; }
        public ResourceKey? Resource { get; private set; }
        public long ResultSequence { get; private set; }
        public long StatusSequence { get; private set; }
        public long EnvelopeSequence { get; private set; }
        public MuleActionResultEvent Result { get; private set; }
        public ControlPlaneActionStatus Status { get; private set; } = ControlPlaneActionStatus.Pending;
        public DateTimeOffset UpdatedOnUtc { get; private set; }
        public List<SequencedProgress> Progress { get; } = [];

        public void ApplyEnvelope(ControlPlaneEventEnvelope envelope)
        {
            if (envelope.Sequence < EnvelopeSequence) return;
            EnvelopeSequence = envelope.Sequence;
            InstanceId = envelope.Agent.InstanceId;
            ActionKey = envelope.ActionKey;
            Lane = envelope.Lane;
            CorrelationId = envelope.CorrelationId;
            Tenant = ReadTenant(envelope.Metadata) ?? Tenant;
            Resource = ReadResource(envelope.Metadata) ?? Resource;
            if (envelope.OccurredOnUtc > UpdatedOnUtc) UpdatedOnUtc = envelope.OccurredOnUtc;
        }

        public void ApplyProgress(long sequence, MuleActionProgressEvent progress)
        {
            if (Progress.Any(x => x.Value.ProgressId == progress.ProgressId)) return;
            Progress.Add(new SequencedProgress(progress));
            Progress.Sort((left, right) => left.Value.Sequence.CompareTo(right.Value.Sequence));
        }

        public void ApplyResult(long sequence, MuleActionResultEvent result)
        {
            if (Result != null && ResultSequence > sequence) return;
            Result = result;
            ResultSequence = sequence;
        }

        public void ApplyExecutionStatus(long sequence)
        {
            if (sequence < StatusSequence) return;
            Status = ControlPlaneActionStatus.Locked;
            StatusSequence = sequence;
        }

        public void ApplyStatus(long sequence, ControlPlaneEventKind kind)
        {
            if (sequence < StatusSequence) return;
            var status = kind switch
            {
                ControlPlaneEventKind.ActionCreated => ControlPlaneActionStatus.Pending,
                ControlPlaneEventKind.ExecutionStarted or ControlPlaneEventKind.AttemptStarted => ControlPlaneActionStatus.Locked,
                ControlPlaneEventKind.AttemptFailed or ControlPlaneEventKind.RetryScheduled => ControlPlaneActionStatus.Pending,
                ControlPlaneEventKind.ActionCompleted or ControlPlaneEventKind.ReplayCompleted => ControlPlaneActionStatus.Completed,
                ControlPlaneEventKind.RetriesExhausted or ControlPlaneEventKind.ReplayFailed => ControlPlaneActionStatus.Failed,
                ControlPlaneEventKind.ActionCancelled => ControlPlaneActionStatus.Cancelled,
                ControlPlaneEventKind.ReplayAccepted => ControlPlaneActionStatus.Replayed,
                _ => Status
            };
            Status = status;
            StatusSequence = sequence;
        }

        public MuleResultActionSummary ToSummary()
        {
            var latest = Progress.LastOrDefault()?.Value;
            return new MuleResultActionSummary
            {
                ServiceId = ServiceId,
                Environment = Environment,
                InstanceId = InstanceId,
                ActionId = ActionId,
                ActionKey = ActionKey,
                Lane = Lane,
                CorrelationId = CorrelationId,
                Tenant = Tenant,
                Resource = Resource,
                ProgressEntries = Progress.Count,
                LatestPercent = latest?.Percent,
                LatestMessage = latest?.Message,
                ResultType = Result?.PayloadType,
                ResultVersion = Result?.PayloadVersion,
                HasResult = Result != null,
                Status = Status,
                UpdatedOnUtc = UpdatedOnUtc
            };
        }

        public Projection Clone()
        {
            var clone = new Projection(ServiceId, Environment, ActionId)
            {
                InstanceId = InstanceId,
                ActionKey = ActionKey,
                Lane = Lane,
                CorrelationId = CorrelationId,
                Tenant = Tenant,
                Resource = Resource,
                ResultSequence = ResultSequence,
                StatusSequence = StatusSequence,
                EnvelopeSequence = EnvelopeSequence,
                Result = Result,
                Status = Status,
                UpdatedOnUtc = UpdatedOnUtc
            };
            clone.Progress.AddRange(Progress);
            return clone;
        }

        private static TenantKey? ReadTenant(IReadOnlyDictionary<string, string> metadata)
            => metadata != null && metadata.TryGetValue(MuleMetadata.Tenant, out var value)
                && !string.IsNullOrWhiteSpace(value) ? TenantKey.From(value) : null;

        private static ResourceKey? ReadResource(IReadOnlyDictionary<string, string> metadata)
            => metadata != null && metadata.TryGetValue(MuleMetadata.Resource, out var value)
                && !string.IsNullOrWhiteSpace(value) ? ResourceKey.From(value) : null;
    }

    private sealed class SequencedProgress
    {
        public SequencedProgress(MuleActionProgressEvent value)
        {
            Value = value;
        }

        public MuleActionProgressEvent Value { get; }
    }
}
