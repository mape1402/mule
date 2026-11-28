namespace Mule.ExecutionPlans;

using Microsoft.Extensions.DependencyInjection;
using Mule.Lifecycle;

internal sealed class MuleExecutionPlanLifecycleSubscriber : IMuleLifecycleSubscriber
{
    private readonly IServiceScopeFactory _scopeFactory;

    public MuleExecutionPlanLifecycleSubscriber(IServiceScopeFactory scopeFactory)
        => _scopeFactory = scopeFactory ?? throw new ArgumentNullException(nameof(scopeFactory));

    public async ValueTask OnEventAsync(MuleLifecycleEvent lifecycleEvent, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(lifecycleEvent);
        var status = lifecycleEvent.Kind switch
        {
            MuleLifecycleEventKind.ActionCompleted => MuleExecutionPlanStepStatus.Completed,
            MuleLifecycleEventKind.RetriesExhausted => MuleExecutionPlanStepStatus.Failed,
            MuleLifecycleEventKind.ActionCancelled => MuleExecutionPlanStepStatus.Cancelled,
            _ => (MuleExecutionPlanStepStatus?)null
        };
        if (!status.HasValue || lifecycleEvent.ActionId == Ulid.Empty) return;
        await using var scope = _scopeFactory.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<MuleExecutionPlanEngine>().ApplyActionStatusAsync(
            lifecycleEvent.ActionId,
            status.Value,
            Error(lifecycleEvent.Payload),
            lifecycleEvent.OccurredOnUtc,
            cancellationToken);
    }

    private static string Error(object payload)
    {
        if (payload == null) return null;
        var property = payload.GetType().GetProperty("Error");
        return property?.GetValue(payload)?.ToString();
    }
}
