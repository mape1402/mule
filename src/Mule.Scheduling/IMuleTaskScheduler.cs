namespace Mule.Scheduling;

public interface IMuleTaskScheduler
{
    ValueTask<MuleTaskReceipt> EnqueueAsync<TTask>(MuleTaskName name, MuleTaskEnqueueOptions options, CancellationToken cancellationToken = default)
        where TTask : class, IMuleTask;

    ValueTask<MuleTaskReceipt> EnqueueAsync<TTask>(MuleTaskName name, Action<MuleTaskEnqueueOptions> configure, CancellationToken cancellationToken = default)
        where TTask : class, IMuleTask;

    ValueTask<MuleTaskReceipt> EnqueueAsync<TTask, TRequest>(MuleTaskName name, TRequest request, MuleTaskEnqueueOptions options, CancellationToken cancellationToken = default)
        where TTask : class, IMuleTask<TRequest>
        where TRequest : notnull;

    ValueTask<MuleTaskReceipt> EnqueueAsync<TTask, TRequest>(MuleTaskName name, TRequest request, Action<MuleTaskEnqueueOptions> configure, CancellationToken cancellationToken = default)
        where TTask : class, IMuleTask<TRequest>
        where TRequest : notnull;

    ValueTask<MuleScheduleReceipt> ScheduleAsync<TTask>(MuleTaskName name, MuleTaskScheduleOptions options, CancellationToken cancellationToken = default)
        where TTask : class, IMuleTask;

    ValueTask<MuleScheduleReceipt> ScheduleAsync<TTask>(MuleTaskName name, Action<MuleTaskScheduleOptions> configure, CancellationToken cancellationToken = default)
        where TTask : class, IMuleTask;

    ValueTask<MuleScheduleReceipt> ScheduleAsync<TTask, TRequest>(MuleTaskName name, TRequest request, MuleTaskScheduleOptions options, CancellationToken cancellationToken = default)
        where TTask : class, IMuleTask<TRequest>
        where TRequest : notnull;

    ValueTask<MuleScheduleReceipt> ScheduleAsync<TTask, TRequest>(MuleTaskName name, TRequest request, Action<MuleTaskScheduleOptions> configure, CancellationToken cancellationToken = default)
        where TTask : class, IMuleTask<TRequest>
        where TRequest : notnull;
}

public readonly record struct MuleTaskReceipt(Ulid OccurrenceId, Ulid? ActionId, MuleTaskName Name);

public readonly record struct MuleScheduleReceipt(Ulid ScheduleId, MuleTaskName Name, long Revision);
