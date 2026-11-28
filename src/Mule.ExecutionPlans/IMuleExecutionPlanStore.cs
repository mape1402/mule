namespace Mule.ExecutionPlans;

public interface IMuleExecutionPlanStore
{
    ValueTask AddAsync(
        MuleExecutionPlan plan,
        IReadOnlyCollection<MuleExecutionPlanStep> steps,
        CancellationToken cancellationToken = default);

    ValueTask<MuleExecutionPlanSnapshot> GetAsync(Ulid planId, CancellationToken cancellationToken = default);

    ValueTask<IReadOnlyCollection<Ulid>> GetActivePlanIdsAsync(CancellationToken cancellationToken = default);

    ValueTask<IReadOnlyCollection<MuleExecutionPlanStep>> ClaimReadyStepsAsync(
        Ulid planId,
        Ulid dispatchToken,
        int batchSize,
        DateTimeOffset lockedUntilUtc,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken = default);

    ValueTask<MuleExecutionPlanStep> MarkEnqueuedAsync(
        Ulid stepId,
        Ulid dispatchToken,
        Ulid actionId,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken = default);

    ValueTask ReleaseDispatchAsync(
        Ulid stepId,
        Ulid dispatchToken,
        string error,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken = default);

    ValueTask<MuleExecutionPlanTransition> ApplyActionStatusAsync(
        Ulid actionId,
        MuleExecutionPlanStepStatus status,
        string error,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken = default);

    ValueTask<IReadOnlyCollection<Ulid>> CancelAsync(
        Ulid planId,
        string reason,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken = default);
}

public interface IMuleExecutionPlanClient
{
    ValueTask<Ulid> StartAsync(
        ExecutionPlanKey key,
        Action<MuleExecutionPlanBuilder> build,
        Action<MuleExecutionPlanOptions> configure = null,
        CancellationToken cancellationToken = default);

    ValueTask<bool> CancelAsync(
        Ulid planId,
        string reason = null,
        CancellationToken cancellationToken = default);

    ValueTask<MuleExecutionPlanSnapshot> GetAsync(
        Ulid planId,
        CancellationToken cancellationToken = default);
}
