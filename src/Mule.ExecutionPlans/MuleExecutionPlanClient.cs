namespace Mule.ExecutionPlans;

using Mule.Lifecycle;

internal sealed class MuleExecutionPlanClient : IMuleExecutionPlanClient
{
    private readonly IMuleExecutionPlanStore _store;
    private readonly IMulePayloadPipeline _payloads;
    private readonly IMuleCancellationService _cancellation;
    private readonly MuleExecutionPlanEngine _engine;
    private readonly MuleExecutionPlanSignal _signal;
    private readonly TimeProvider _timeProvider;

    public MuleExecutionPlanClient(
        IMuleExecutionPlanStore store,
        IMulePayloadPipeline payloads,
        IMuleCancellationService cancellation,
        MuleExecutionPlanEngine engine,
        MuleExecutionPlanSignal signal,
        TimeProvider timeProvider)
    {
        _store = store ?? throw new ArgumentNullException(nameof(store));
        _payloads = payloads ?? throw new ArgumentNullException(nameof(payloads));
        _cancellation = cancellation ?? throw new ArgumentNullException(nameof(cancellation));
        _engine = engine ?? throw new ArgumentNullException(nameof(engine));
        _signal = signal ?? throw new ArgumentNullException(nameof(signal));
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
    }

    public async ValueTask<Ulid> StartAsync(
        ExecutionPlanKey key,
        Action<MuleExecutionPlanBuilder> build,
        Action<MuleExecutionPlanOptions> configure = null,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(key.Value)) throw new ArgumentException("An execution plan key is required.", nameof(key));
        ArgumentNullException.ThrowIfNull(build);
        var builder = new MuleExecutionPlanBuilder();
        build(builder);
        var definitions = builder.Build();
        var options = new MuleExecutionPlanOptions();
        configure?.Invoke(options);
        var now = _timeProvider.GetUtcNow();
        var plan = new MuleExecutionPlan
        {
            Key = key,
            Status = MuleExecutionPlanStatus.Running,
            FailureMode = options.FailureMode,
            CorrelationId = string.IsNullOrWhiteSpace(options.CorrelationId) ? $"plan-{Ulid.NewUlid()}" : options.CorrelationId,
            Tenant = options.Tenant,
            Resource = options.Resource,
            CreatedOnUtc = now,
            UpdatedOnUtc = now
        };
        var steps = new List<MuleExecutionPlanStep>(definitions.Count);
        foreach (var definition in definitions)
        {
            var serialized = await _payloads.SerializeAsync(
                definition.ActionKey,
                definition.Payload,
                definition.Options.PayloadVersion,
                cancellationToken);
            steps.Add(new MuleExecutionPlanStep
            {
                PlanId = plan.Id,
                Key = definition.Key,
                ActionKey = definition.ActionKey,
                Dependencies = ExecutionPlanDependencies.Serialize(definition.DependsOn),
                Payload = serialized.Content,
                PayloadType = serialized.Type,
                PayloadClrType = definition.Payload.GetType().AssemblyQualifiedName,
                PayloadVersion = serialized.Version,
                Lane = definition.Options.Lane,
                Status = MuleExecutionPlanStepStatus.Pending,
                CreatedOnUtc = now,
                UpdatedOnUtc = now
            });
        }
        await _store.AddAsync(plan, steps, cancellationToken);
        await _engine.PublishPlanAsync(plan, cancellationToken);
        foreach (var step in steps) await _engine.PublishStepAsync(plan, step, cancellationToken);
        _signal.Pulse(plan.Id);
        return plan.Id;
    }

    public async ValueTask<bool> CancelAsync(
        Ulid planId,
        string reason = null,
        CancellationToken cancellationToken = default)
    {
        if (planId == Ulid.Empty) throw new ArgumentException("An execution plan ID is required.", nameof(planId));
        var actions = await _store.CancelAsync(planId, reason, _timeProvider.GetUtcNow(), cancellationToken);
        var snapshot = await _store.GetAsync(planId, cancellationToken);
        if (snapshot?.Plan.Status != MuleExecutionPlanStatus.Cancelled) return false;
        foreach (var actionId in actions) await _cancellation.CancelAsync(actionId, cancellationToken);
        await _engine.PublishPlanAsync(snapshot.Plan, cancellationToken);
        return true;
    }

    public ValueTask<MuleExecutionPlanSnapshot> GetAsync(Ulid planId, CancellationToken cancellationToken = default)
    {
        if (planId == Ulid.Empty) throw new ArgumentException("An execution plan ID is required.", nameof(planId));
        return _store.GetAsync(planId, cancellationToken);
    }
}
