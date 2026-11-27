namespace Mule.Scheduling;

public interface IMuleTaskOptionsFilter
{
    ValueTask ApplyAsync(MuleTaskEnqueueFilterContext context, CancellationToken cancellationToken);

    ValueTask ApplyAsync(MuleTaskScheduleFilterContext context, CancellationToken cancellationToken);
}

public sealed record MuleTaskEnqueueFilterContext(
    MuleTaskKey TaskKey,
    MuleTaskName Name,
    MuleTaskEnqueueOptions Options);

public sealed record MuleTaskScheduleFilterContext(
    MuleTaskKey TaskKey,
    MuleTaskName Name,
    MuleTaskScheduleOptions Options);
