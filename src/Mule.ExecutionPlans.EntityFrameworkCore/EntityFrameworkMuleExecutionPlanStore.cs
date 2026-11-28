namespace Mule.ExecutionPlans.EntityFrameworkCore;

using Microsoft.EntityFrameworkCore;

internal sealed class EntityFrameworkMuleExecutionPlanStore<TDbContext> : IMuleExecutionPlanStore
    where TDbContext : DbContext
{
    private readonly TDbContext _dbContext;

    public EntityFrameworkMuleExecutionPlanStore(TDbContext dbContext)
        => _dbContext = dbContext ?? throw new ArgumentNullException(nameof(dbContext));

    public async ValueTask AddAsync(
        MuleExecutionPlan plan,
        IReadOnlyCollection<MuleExecutionPlanStep> steps,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(plan);
        ArgumentNullException.ThrowIfNull(steps);
        await _dbContext.AddAsync(plan, cancellationToken);
        await _dbContext.AddRangeAsync(steps, cancellationToken);
        await _dbContext.SaveChangesAsync(cancellationToken);
    }

    public async ValueTask<MuleExecutionPlanSnapshot> GetAsync(
        Ulid planId,
        CancellationToken cancellationToken = default)
    {
        var plan = await _dbContext.Set<MuleExecutionPlan>().AsNoTracking()
            .SingleOrDefaultAsync(x => x.Id == planId, cancellationToken);
        if (plan == null) return null;
        var steps = await _dbContext.Set<MuleExecutionPlanStep>().AsNoTracking()
            .Where(x => x.PlanId == planId)
            .OrderBy(x => x.CreatedOnUtc)
            .ThenBy(x => x.Id)
            .ToArrayAsync(cancellationToken);
        return new MuleExecutionPlanSnapshot { Plan = plan, Steps = steps };
    }

    public async ValueTask<IReadOnlyCollection<Ulid>> GetActivePlanIdsAsync(
        CancellationToken cancellationToken = default)
        => await _dbContext.Set<MuleExecutionPlan>().AsNoTracking()
            .Where(x => x.Status == MuleExecutionPlanStatus.Running)
            .OrderBy(x => x.CreatedOnUtc)
            .Select(x => x.Id)
            .ToArrayAsync(cancellationToken);

    public async ValueTask<IReadOnlyCollection<MuleExecutionPlanStep>> ClaimReadyStepsAsync(
        Ulid planId,
        Ulid dispatchToken,
        int batchSize,
        DateTimeOffset lockedUntilUtc,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken = default)
    {
        if (!await _dbContext.Set<MuleExecutionPlan>().AsNoTracking()
                .AnyAsync(x => x.Id == planId && x.Status == MuleExecutionPlanStatus.Running, cancellationToken))
            return Array.Empty<MuleExecutionPlanStep>();

        var steps = await _dbContext.Set<MuleExecutionPlanStep>().AsNoTracking()
            .Where(x => x.PlanId == planId)
            .OrderBy(x => x.CreatedOnUtc)
            .ThenBy(x => x.Id)
            .ToArrayAsync(cancellationToken);
        var completed = steps.Where(x => x.Status == MuleExecutionPlanStepStatus.Completed)
            .Select(x => x.Key)
            .ToHashSet();
        var candidates = steps.Where(x =>
                (x.Status == MuleExecutionPlanStepStatus.Pending
                 || x.Status == MuleExecutionPlanStepStatus.Dispatching && x.LockedUntilUtc <= nowUtc)
                && ExecutionPlanDependencies.Deserialize(x.Dependencies).All(completed.Contains))
            .Take(Math.Max(1, batchSize))
            .ToArray();
        var claimed = new List<MuleExecutionPlanStep>(candidates.Length);
        foreach (var candidate in candidates)
        {
            var current = _dbContext.Set<MuleExecutionPlanStep>().Local
                .FirstOrDefault(x => x.Id == candidate.Id);
            if (current == null)
            {
                current = candidate;
                _dbContext.Attach(current);
            }
            if (current.Status != MuleExecutionPlanStepStatus.Pending
                && (current.Status != MuleExecutionPlanStepStatus.Dispatching || current.LockedUntilUtc > nowUtc))
                continue;
            current.Status = MuleExecutionPlanStepStatus.Dispatching;
            current.ConcurrencyToken = Ulid.NewUlid();
            current.DispatchToken = dispatchToken;
            current.LockedUntilUtc = lockedUntilUtc;
            current.UpdatedOnUtc = nowUtc;
            if (!await TrySaveChangesAsync(cancellationToken)) continue;
            claimed.Add(Clone(current));
        }
        return claimed;
    }

    public async ValueTask<MuleExecutionPlanStep> MarkEnqueuedAsync(
        Ulid stepId,
        Ulid dispatchToken,
        Ulid actionId,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken = default)
    {
        var step = await _dbContext.Set<MuleExecutionPlanStep>()
            .SingleOrDefaultAsync(x => x.Id == stepId, cancellationToken);
        if (step == null || step.Status != MuleExecutionPlanStepStatus.Dispatching || step.DispatchToken != dispatchToken)
            return null;
        step.Status = MuleExecutionPlanStepStatus.Enqueued;
        step.ConcurrencyToken = Ulid.NewUlid();
        step.ActionId = actionId;
        step.DispatchToken = null;
        step.LockedUntilUtc = null;
        step.Error = null;
        step.UpdatedOnUtc = nowUtc;
        return await TrySaveChangesAsync(cancellationToken) ? Clone(step) : null;
    }

    public async ValueTask ReleaseDispatchAsync(
        Ulid stepId,
        Ulid dispatchToken,
        string error,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken = default)
    {
        var step = await _dbContext.Set<MuleExecutionPlanStep>()
            .SingleOrDefaultAsync(x => x.Id == stepId, cancellationToken);
        if (step == null || step.Status != MuleExecutionPlanStepStatus.Dispatching || step.DispatchToken != dispatchToken)
            return;
        step.Status = MuleExecutionPlanStepStatus.Pending;
        step.ConcurrencyToken = Ulid.NewUlid();
        step.DispatchToken = null;
        step.LockedUntilUtc = null;
        step.Error = error;
        step.UpdatedOnUtc = nowUtc;
        await TrySaveChangesAsync(cancellationToken);
    }

    public async ValueTask<MuleExecutionPlanTransition> ApplyActionStatusAsync(
        Ulid actionId,
        MuleExecutionPlanStepStatus status,
        string error,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken = default)
    {
        var candidate = await _dbContext.Set<MuleExecutionPlanStep>()
            .SingleOrDefaultAsync(x => x.ActionId == actionId, cancellationToken);
        if (candidate == null || IsTerminal(candidate.Status)) return new MuleExecutionPlanTransition();
        candidate.Status = status;
        candidate.ConcurrencyToken = Ulid.NewUlid();
        candidate.Error = error;
        candidate.UpdatedOnUtc = nowUtc;
        candidate.CompletedOnUtc = nowUtc;
        var plan = await _dbContext.Set<MuleExecutionPlan>()
            .SingleAsync(x => x.Id == candidate.PlanId, cancellationToken);
        var steps = await _dbContext.Set<MuleExecutionPlanStep>()
            .Where(x => x.PlanId == candidate.PlanId)
            .ToArrayAsync(cancellationToken);
        ApplyFailurePolicy(plan, candidate, steps, nowUtc);
        CompletePlanWhenTerminal(plan, steps, nowUtc);
        if (!await TrySaveChangesAsync(cancellationToken)) return new MuleExecutionPlanTransition();
        return new MuleExecutionPlanTransition
        {
            Changed = true,
            Plan = Clone(plan),
            Step = Clone(candidate)
        };
    }

    public async ValueTask<IReadOnlyCollection<Ulid>> CancelAsync(
        Ulid planId,
        string reason,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken = default)
    {
        var plan = await _dbContext.Set<MuleExecutionPlan>()
            .SingleOrDefaultAsync(x => x.Id == planId, cancellationToken);
        if (plan?.Status != MuleExecutionPlanStatus.Running) return Array.Empty<Ulid>();
        var steps = await _dbContext.Set<MuleExecutionPlanStep>()
            .Where(x => x.PlanId == planId)
            .ToArrayAsync(cancellationToken);
        plan.Status = MuleExecutionPlanStatus.Cancelled;
        plan.ConcurrencyToken = Ulid.NewUlid();
        plan.Error = reason;
        plan.UpdatedOnUtc = nowUtc;
        plan.CompletedOnUtc = nowUtc;
        var actions = steps.Where(x => x.Status == MuleExecutionPlanStepStatus.Enqueued && x.ActionId.HasValue)
            .Select(x => x.ActionId.Value)
            .ToArray();
        foreach (var step in steps.Where(x =>
                     x.Status is MuleExecutionPlanStepStatus.Pending or MuleExecutionPlanStepStatus.Dispatching))
            Skip(step, reason, nowUtc);
        await _dbContext.SaveChangesAsync(cancellationToken);
        return actions;
    }

    private static void ApplyFailurePolicy(
        MuleExecutionPlan plan,
        MuleExecutionPlanStep changed,
        IReadOnlyCollection<MuleExecutionPlanStep> steps,
        DateTimeOffset nowUtc)
    {
        if (changed.Status == MuleExecutionPlanStepStatus.Completed) return;
        if (plan.FailureMode == MuleExecutionPlanFailureMode.FailPlan)
        {
            foreach (var pending in steps.Where(x =>
                         x.Status is MuleExecutionPlanStepStatus.Pending or MuleExecutionPlanStepStatus.Dispatching))
                Skip(pending, changed.Error, nowUtc);
            plan.Status = MuleExecutionPlanStatus.Failed;
            plan.ConcurrencyToken = Ulid.NewUlid();
            plan.Error = changed.Error;
            plan.UpdatedOnUtc = nowUtc;
            plan.CompletedOnUtc = nowUtc;
            return;
        }

        var blocked = new HashSet<ExecutionPlanStepKey> { changed.Key };
        var found = true;
        while (found)
        {
            found = false;
            foreach (var candidate in steps.Where(x =>
                         x.Status is MuleExecutionPlanStepStatus.Pending or MuleExecutionPlanStepStatus.Dispatching))
            {
                if (!ExecutionPlanDependencies.Deserialize(candidate.Dependencies).Any(blocked.Contains)) continue;
                Skip(candidate, changed.Error, nowUtc);
                found |= blocked.Add(candidate.Key);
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
        plan.Error ??= steps.FirstOrDefault(x =>
            x.Status is MuleExecutionPlanStepStatus.Failed or MuleExecutionPlanStepStatus.Cancelled)?.Error;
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

    private async ValueTask<bool> TrySaveChangesAsync(CancellationToken cancellationToken)
    {
        try
        {
            await _dbContext.SaveChangesAsync(cancellationToken);
            return true;
        }
        catch (DbUpdateConcurrencyException)
        {
            foreach (var entry in _dbContext.ChangeTracker.Entries().Where(entry =>
                         entry.State != EntityState.Unchanged
                         && (entry.Entity is MuleExecutionPlan || entry.Entity is MuleExecutionPlanStep)))
                entry.State = EntityState.Detached;
            return false;
        }
    }
}
