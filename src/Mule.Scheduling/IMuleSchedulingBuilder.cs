namespace Mule.Scheduling;

using System.Reflection;
using Microsoft.Extensions.DependencyInjection;

public interface IMuleSchedulingBuilder
{
    IServiceCollection Services { get; }

    IMuleSchedulingBuilder Configure(Action<MuleSchedulingSettings> configure);

    IMuleSchedulingBuilder AddTasksFromAssembly(Assembly assembly);

    IMuleSchedulingBuilder AddTasksFromAssemblyContaining<TMarker>();

    IMuleSchedulingBuilder AddTask<TTask>() where TTask : class, IMuleTask;

    IMuleSchedulingBuilder AddTask<TTask>(
        MuleTaskName name,
        Action<MuleTaskScheduleOptions> configure)
        where TTask : class, IMuleTask;

    IMuleSchedulingBuilder AddTask<TTask>(
        MuleTaskName name,
        Action<IServiceProvider, MuleTaskScheduleOptions> configure)
        where TTask : class, IMuleTask;

    IMuleSchedulingBuilder AddTask<TTask, TRequest>()
        where TTask : class, IMuleTask<TRequest>
        where TRequest : notnull;

    IMuleSchedulingBuilder AddTask<TTask, TRequest>(
        MuleTaskName name,
        TRequest request,
        Action<MuleTaskScheduleOptions> configure)
        where TTask : class, IMuleTask<TRequest>
        where TRequest : notnull;

    IMuleSchedulingBuilder AddTask<TTask, TRequest>(
        MuleTaskName name,
        Func<IServiceProvider, TRequest> requestFactory,
        Action<IServiceProvider, MuleTaskScheduleOptions> configure)
        where TTask : class, IMuleTask<TRequest>
        where TRequest : notnull;
}

public sealed class MuleSchedulingSettings
{
    public MuleSchedulingMode Mode { get; set; } = MuleSchedulingMode.Scheduled;

    public TimeSpan PollingInterval { get; set; } = TimeSpan.FromMinutes(1);

    public TimeSpan LockTimeout { get; set; } = TimeSpan.FromMinutes(2);

    public int ScheduleBatchSize { get; set; } = 100;

    public int OccurrenceBatchSize { get; set; } = 500;

    public TimeSpan MaterializationRetryDelay { get; set; } = TimeSpan.FromSeconds(5);

    public string InstanceId { get; set; } = $"{Environment.MachineName}-{Environment.ProcessId}";

    public TimeSpan CompletedOccurrenceRetention { get; set; } = TimeSpan.FromDays(30);

    public TimeSpan CleanupInterval { get; set; } = TimeSpan.FromHours(1);

    public int CleanupBatchSize { get; set; } = 500;
}

public enum MuleSchedulingMode
{
    Scheduled = 0,
    Polling = 1
}
