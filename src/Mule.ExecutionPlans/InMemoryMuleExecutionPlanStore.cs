namespace Mule.ExecutionPlans;

internal sealed class InMemoryMuleExecutionPlanStore : IMuleExecutionPlanStore
{
    private readonly object _gate = new();
    private readonly Dictionary<Ulid, MuleExecutionPlan> _plans = [];
    private readonly Dictionary<Ulid, List<MuleExecutionPlanStep>> _steps = [];

    public ValueTask AddAsync(
        MuleExecutionPlan plan,
        IReadOnlyCollection<MuleExecutionPlanStep> steps,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(plan);
        ArgumentNullException.ThrowIfNull(steps);
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (_plans.ContainsKey(plan.Id)) throw new InvalidOperationException($"Execution plan '{plan.Id}' already exists.");
            _plans.Add(plan.Id, Clone(plan));
            _steps.Add(plan.Id, steps.Select(Clone).ToList());
        }
        return ValueTask.CompletedTask;
    }

    public ValueTask<MuleExecutionPlanSnapshot> GetAsync(Ulid planId, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_plans.TryGetValue(planId, out var plan)) return ValueTask.FromResult<MuleExecutionPlanSnapshot>(null);
            return ValueTask.FromResult(new MuleExecutionPlanSnapshot
            {
                Plan = Clone(plan),
                Steps = CloneSteps(_steps[planId])
            });
        }
    }

    public ValueTask<IReadOnlyCollection<Ulid>> GetActivePlanIdsAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
            return ValueTask.FromResult<IReadOnlyCollection<Ulid>>(
                _plans.Values.Where(x => x.Status == MuleExecutionPlanStatus.Running).Select(x => x.Id).ToArray());
    }

    public ValueTask<IReadOnlyCollection<MuleExecutionPlanStep>> ClaimReadyStepsAsync(
        Ulid planId,
        Ulid dispatchToken,
        int batchSize,
        DateTimeOffset lockedUntilUtc,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_plans.TryGetValue(planId, out var plan) || plan.Status != MuleExecutionPlanStatus.Running)
                return ValueTask.FromResult<IReadOnlyCollection<MuleExecutionPlanStep>>(Array.Empty<MuleExecutionPlanStep>());
            var steps = _steps[planId];
            var completed = steps.Where(x => x.Status == MuleExecutionPlanStepStatus.Completed)
                .Select(x => x.Key).ToHashSet();
            var claimed = steps
                .Where(x => (x.Status == MuleExecutionPlanStepStatus.Pending
                             || x.Status == MuleExecutionPlanStepStatus.Dispatching && x.LockedUntilUtc <= nowUtc)
                            && ExecutionPlanDependencies.Deserialize(x.Dependencies).All(completed.Contains))
                .Take(Math.Max(1, batchSize))
                .ToArray();
            foreach (var step in claimed)
            {
                step.Status = MuleExecutionPlanStepStatus.Dispatching;
                step.ConcurrencyToken = Ulid.NewUlid();
                step.DispatchToken = dispatchToken;
                step.LockedUntilUtc = lockedUntilUtc;
                step.UpdatedOnUtc = nowUtc;
            }
            return ValueTask.FromResult<IReadOnlyCollection<MuleExecutionPlanStep>>(CloneSteps(claimed));
        }
    }

    public ValueTask<MuleExecutionPlanStep> MarkEnqueuedAsync(
        Ulid stepId,
        Ulid dispatchToken,
        Ulid actionId,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            var step = FindStep(stepId);
            if (step == null || step.Status != MuleExecutionPlanStepStatus.Dispatching || step.DispatchToken != dispatchToken)
                return ValueTask.FromResult<MuleExecutionPlanStep>(null);
            step.Status = MuleExecutionPlanStepStatus.Enqueued;
            step.ConcurrencyToken = Ulid.NewUlid();
            step.ActionId = actionId;
            step.DispatchToken = null;
            step.LockedUntilUtc = null;
            step.Error = null;
            step.UpdatedOnUtc = nowUtc;
            return ValueTask.FromResult(Clone(step));
        }
    }

    public ValueTask ReleaseDispatchAsync(
        Ulid stepId,
        Ulid dispatchToken,
        string error,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            var step = FindStep(stepId);
            if (step?.Status == MuleExecutionPlanStepStatus.Dispatching && step.DispatchToken == dispatchToken)
            {
                step.Status = MuleExecutionPlanStepStatus.Pending;
                step.ConcurrencyToken = Ulid.NewUlid();
                step.DispatchToken = null;
                step.LockedUntilUtc = null;
                step.Error = error;
                step.UpdatedOnUtc = nowUtc;
            }
        }
        return ValueTask.CompletedTask;
    }

    public ValueTask<MuleExecutionPlanTransition> ApplyActionStatusAsync(
        Ulid actionId,
        MuleExecutionPlanStepStatus status,
        string error,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            var step = _steps.Values.SelectMany(x => x).FirstOrDefault(x => x.ActionId == actionId);
            if (step == null || IsTerminal(step.Status))
                return ValueTask.FromResult(new MuleExecutionPlanTransition());
            step.Status = status;
            step.ConcurrencyToken = Ulid.NewUlid();
            step.Error = error;
            step.UpdatedOnUtc = nowUtc;
            step.CompletedOnUtc = nowUtc;
            var plan = _plans[step.PlanId];
            var planSteps = _steps[plan.Id];
            ApplyFailurePolicy(plan, step, planSteps, nowUtc);
            CompletePlanWhenTerminal(plan, planSteps, nowUtc);
            return ValueTask.FromResult(new MuleExecutionPlanTransition
            {
                Changed = true,
                Plan = Clone(plan),
                Step = Clone(step)
            });
        }
    }

    public ValueTask<IReadOnlyCollection<Ulid>> CancelAsync(
        Ulid planId,
        string reason,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_plans.TryGetValue(planId, out var plan) || plan.Status != MuleExecutionPlanStatus.Running)
                return ValueTask.FromResult<IReadOnlyCollection<Ulid>>(Array.Empty<Ulid>());
            plan.Status = MuleExecutionPlanStatus.Cancelled;
            plan.ConcurrencyToken = Ulid.NewUlid();
            plan.Error = reason;
            plan.UpdatedOnUtc = nowUtc;
            plan.CompletedOnUtc = nowUtc;
            var steps = _steps[planId];
            var actionIds = steps.Where(x => x.Status == MuleExecutionPlanStepStatus.Enqueued && x.ActionId.HasValue)
                .Select(x => x.ActionId.Value).ToArray();
            foreach (var step in steps.Where(x => x.Status is MuleExecutionPlanStepStatus.Pending or MuleExecutionPlanStepStatus.Dispatching))
            {
                step.Status = MuleExecutionPlanStepStatus.Skipped;
                step.Error = reason;
                step.DispatchToken = null;
                step.LockedUntilUtc = null;
                step.UpdatedOnUtc = nowUtc;
                step.CompletedOnUtc = nowUtc;
            }
            return ValueTask.FromResult<IReadOnlyCollection<Ulid>>(actionIds);
        }
    }

    private MuleExecutionPlanStep FindStep(Ulid stepId)
        => _steps.Values.SelectMany(x => x).FirstOrDefault(x => x.Id == stepId);

    private static void ApplyFailurePolicy(
        MuleExecutionPlan plan,
        MuleExecutionPlanStep failed,
        IReadOnlyCollection<MuleExecutionPlanStep> steps,
        DateTimeOffset nowUtc)
    {
        if (failed.Status == MuleExecutionPlanStepStatus.Completed) return;
        if (plan.FailureMode == MuleExecutionPlanFailureMode.FailPlan)
        {
            foreach (var pending in steps.Where(x => x.Status is MuleExecutionPlanStepStatus.Pending or MuleExecutionPlanStepStatus.Dispatching))
                Skip(pending, failed.Error, nowUtc);
            plan.Status = MuleExecutionPlanStatus.Failed;
            plan.ConcurrencyToken = Ulid.NewUlid();
            plan.Error = failed.Error;
            plan.UpdatedOnUtc = nowUtc;
            plan.CompletedOnUtc = nowUtc;
            return;
        }

        var blocked = new HashSet<ExecutionPlanStepKey> { failed.Key };
        var changed = true;
        while (changed)
        {
            changed = false;
            foreach (var candidate in steps.Where(x => x.Status is MuleExecutionPlanStepStatus.Pending or MuleExecutionPlanStepStatus.Dispatching))
            {
                if (!ExecutionPlanDependencies.Deserialize(candidate.Dependencies).Any(blocked.Contains)) continue;
                Skip(candidate, failed.Error, nowUtc);
                changed |= blocked.Add(candidate.Key);
            }
        }
    }

    private static void CompletePlanWhenTerminal(
        MuleExecutionPlan plan,
        IReadOnlyCollection<MuleExecutionPlanStep> steps,
        DateTimeOffset nowUtc)
    {
        if (plan.Status != MuleExecutionPlanStatus.Running || steps.Any(x => !IsTerminal(x.Status))) return;
        plan.Status = steps.All(x => x.Status == MuleExecutionPlanStepStatus.Completed)
            ? MuleExecutionPlanStatus.Completed
            : MuleExecutionPlanStatus.Failed;
        plan.ConcurrencyToken = Ulid.NewUlid();
        plan.Error ??= steps.FirstOrDefault(x => x.Status is MuleExecutionPlanStepStatus.Failed or MuleExecutionPlanStepStatus.Cancelled)?.Error;
        plan.UpdatedOnUtc = nowUtc;
        plan.CompletedOnUtc = nowUtc;
    }

    private static void Skip(MuleExecutionPlanStep step, string error, DateTimeOffset nowUtc)
    {
        step.Status = MuleExecutionPlanStepStatus.Skipped;
        step.ConcurrencyToken = Ulid.NewUlid();
        step.Error = error;
        step.DispatchToken = null;
        step.LockedUntilUtc = null;
        step.UpdatedOnUtc = nowUtc;
        step.CompletedOnUtc = nowUtc;
    }

    private static bool IsTerminal(MuleExecutionPlanStepStatus status)
        => status is MuleExecutionPlanStepStatus.Completed or MuleExecutionPlanStepStatus.Failed
            or MuleExecutionPlanStepStatus.Cancelled or MuleExecutionPlanStepStatus.Skipped;

    private static MuleExecutionPlan Clone(MuleExecutionPlan value) => new()
    {
        Id = value.Id, ConcurrencyToken = value.ConcurrencyToken, Key = value.Key,
        Status = value.Status, FailureMode = value.FailureMode,
        CorrelationId = value.CorrelationId, Tenant = value.Tenant, Resource = value.Resource,
        Error = value.Error, CreatedOnUtc = value.CreatedOnUtc, UpdatedOnUtc = value.UpdatedOnUtc,
        CompletedOnUtc = value.CompletedOnUtc
    };

    private static MuleExecutionPlanStep Clone(MuleExecutionPlanStep value) => new()
    {
        Id = value.Id, ConcurrencyToken = value.ConcurrencyToken, PlanId = value.PlanId,
        Key = value.Key, ActionKey = value.ActionKey,
        Dependencies = value.Dependencies, Payload = value.Payload, PayloadType = value.PayloadType,
        PayloadClrType = value.PayloadClrType,
        PayloadVersion = value.PayloadVersion, Lane = value.Lane, Status = value.Status,
        ActionId = value.ActionId, DispatchToken = value.DispatchToken, LockedUntilUtc = value.LockedUntilUtc,
        Error = value.Error, CreatedOnUtc = value.CreatedOnUtc, UpdatedOnUtc = value.UpdatedOnUtc,
        CompletedOnUtc = value.CompletedOnUtc
    };

    private static IReadOnlyCollection<MuleExecutionPlanStep> CloneSteps(
        IEnumerable<MuleExecutionPlanStep> values)
    {
        var clones = new List<MuleExecutionPlanStep>();
        foreach (var value in values) clones.Add(Clone(value));
        return clones;
    }
}
