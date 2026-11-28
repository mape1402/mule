namespace Mule.ExecutionPlans;

using Microsoft.Extensions.Options;
using Mule.Lifecycle;

internal sealed class MuleExecutionPlanEngine
{
    private readonly IMuleExecutionPlanStore _store;
    private readonly IMuleClient _client;
    private readonly IMuleExecutionStorage _actions;
    private readonly IMulePayloadPipeline _payloads;
    private readonly IMuleLifecycleObserver _lifecycle;
    private readonly MuleExecutionPlanSignal _signal;
    private readonly MuleExecutionPlansOptions _options;
    private readonly TimeProvider _timeProvider;

    public MuleExecutionPlanEngine(
        IMuleExecutionPlanStore store,
        IMuleClient client,
        IMuleExecutionStorage actions,
        IMulePayloadPipeline payloads,
        IMuleLifecycleObserver lifecycle,
        MuleExecutionPlanSignal signal,
        IOptions<MuleExecutionPlansOptions> options,
        TimeProvider timeProvider)
    {
        _store = store ?? throw new ArgumentNullException(nameof(store));
        _client = client ?? throw new ArgumentNullException(nameof(client));
        _actions = actions ?? throw new ArgumentNullException(nameof(actions));
        _payloads = payloads ?? throw new ArgumentNullException(nameof(payloads));
        _lifecycle = lifecycle ?? throw new ArgumentNullException(nameof(lifecycle));
        _signal = signal ?? throw new ArgumentNullException(nameof(signal));
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
    }

    public async ValueTask AdvanceAsync(Ulid planId, CancellationToken cancellationToken)
    {
        var snapshot = await _store.GetAsync(planId, cancellationToken);
        if (snapshot?.Plan.Status != MuleExecutionPlanStatus.Running) return;
        foreach (var step in snapshot.Steps.Where(x => x.Status == MuleExecutionPlanStepStatus.Enqueued && x.ActionId.HasValue))
        {
            var action = await _actions.FindActionAsync(step.ActionId.Value, cancellationToken);
            if (action == null) continue;
            var status = action.Status switch
            {
                DurableActionStatus.Completed => MuleExecutionPlanStepStatus.Completed,
                DurableActionStatus.Failed => MuleExecutionPlanStepStatus.Failed,
                DurableActionStatus.Cancelled => MuleExecutionPlanStepStatus.Cancelled,
                _ => (MuleExecutionPlanStepStatus?)null
            };
            if (status.HasValue)
                await ApplyActionStatusAsync(action.Id, status.Value, action.LastError, _timeProvider.GetUtcNow(), cancellationToken);
        }

        snapshot = await _store.GetAsync(planId, cancellationToken);
        if (snapshot?.Plan.Status != MuleExecutionPlanStatus.Running) return;
        var now = _timeProvider.GetUtcNow();
        var token = Ulid.NewUlid();
        var claimed = await _store.ClaimReadyStepsAsync(
            planId,
            token,
            Math.Max(1, _options.DispatchBatchSize),
            now.Add(Normalize(_options.DispatchLockDuration, TimeSpan.FromMinutes(1))),
            now,
            cancellationToken);
        foreach (var step in claimed)
            await DispatchAsync(snapshot.Plan, step, token, cancellationToken);
        if (claimed.Count >= Math.Max(1, _options.DispatchBatchSize)) _signal.Pulse(planId);
    }

    public async ValueTask ApplyActionStatusAsync(
        Ulid actionId,
        MuleExecutionPlanStepStatus status,
        string error,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken)
    {
        var transition = await _store.ApplyActionStatusAsync(actionId, status, error, nowUtc, cancellationToken);
        if (!transition.Changed) return;
        await PublishStepAsync(transition.Plan, transition.Step, cancellationToken);
        await PublishPlanAsync(transition.Plan, cancellationToken);
        if (transition.Plan.Status == MuleExecutionPlanStatus.Running) _signal.Pulse(transition.Plan.Id);
    }

    public ValueTask PublishPlanAsync(MuleExecutionPlan plan, CancellationToken cancellationToken)
        => _lifecycle.OnEventAsync(new MuleLifecycleEvent
        {
            Kind = MuleLifecycleEventKind.ExecutionPlanChanged,
            ActionKey = ActionKey.From("mule.execution-plan"),
            CorrelationId = plan.CorrelationId,
            OccurredOnUtc = plan.UpdatedOnUtc,
            Metadata = Metadata(plan),
            Payload = new MuleExecutionPlanChangedEvent(
                plan.Id, plan.Key.Value, plan.Status, plan.CorrelationId,
                plan.Tenant?.Value, plan.Resource?.Value, plan.Error, plan.UpdatedOnUtc)
        }, cancellationToken);

    private async ValueTask DispatchAsync(
        MuleExecutionPlan plan,
        MuleExecutionPlanStep step,
        Ulid token,
        CancellationToken cancellationToken)
    {
        try
        {
            var payloadType = Type.GetType(step.PayloadClrType, throwOnError: true);
            var payload = await _payloads.DeserializeAsync(new DurableAction
            {
                Key = step.ActionKey,
                Payload = step.Payload,
                PayloadType = step.PayloadType,
                PayloadVersion = step.PayloadVersion
            }, payloadType, cancellationToken);
            var actionId = await _client.EnqueueAsync(step.ActionKey, payload, options =>
            {
                options.Lane = step.Lane;
                options.CorrelationId = plan.CorrelationId;
                options.DeduplicationKey = $"mule-plan:{plan.Id}:{step.Key.Value}";
                options.PayloadVersion = step.PayloadVersion;
                options.Tenant = plan.Tenant;
                options.Resource = plan.Resource;
                options.Metadata[MuleExecutionPlanMetadata.PlanId] = plan.Id.ToString();
                options.Metadata[MuleExecutionPlanMetadata.StepKey] = step.Key.Value;
            }, cancellationToken);
            var enqueued = await _store.MarkEnqueuedAsync(step.Id, token, actionId, _timeProvider.GetUtcNow(), cancellationToken);
            if (enqueued != null) await PublishStepAsync(plan, enqueued, cancellationToken);
        }
        catch (Exception exception) when (exception is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            await _store.ReleaseDispatchAsync(step.Id, token, exception.Message, _timeProvider.GetUtcNow(), cancellationToken);
        }
    }

    internal ValueTask PublishStepAsync(
        MuleExecutionPlan plan,
        MuleExecutionPlanStep step,
        CancellationToken cancellationToken)
        => _lifecycle.OnEventAsync(new MuleLifecycleEvent
        {
            Kind = MuleLifecycleEventKind.ExecutionPlanStepChanged,
            ActionId = step.ActionId ?? Ulid.Empty,
            ActionKey = step.ActionKey,
            Lane = step.Lane,
            CorrelationId = plan.CorrelationId,
            OccurredOnUtc = step.UpdatedOnUtc,
            Metadata = Metadata(plan),
            Payload = new MuleExecutionPlanStepChangedEvent(
                plan.Id, step.Id, step.Key.Value, step.ActionKey.Value, step.ActionId,
                step.Status, step.Error, step.UpdatedOnUtc,
                ExecutionPlanDependencies.Deserialize(step.Dependencies).Select(x => x.Value).ToArray(),
                step.Lane)
        }, cancellationToken);

    private static IReadOnlyDictionary<string, string> Metadata(MuleExecutionPlan plan)
    {
        var metadata = new Dictionary<string, string> { [MuleExecutionPlanMetadata.PlanId] = plan.Id.ToString() };
        if (plan.Tenant is { } tenant) metadata[MuleMetadata.Tenant] = tenant.Value;
        if (plan.Resource is { } resource) metadata[MuleMetadata.Resource] = resource.Value;
        return metadata;
    }

    private static TimeSpan Normalize(TimeSpan value, TimeSpan fallback) => value <= TimeSpan.Zero ? fallback : value;
}
