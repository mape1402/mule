namespace Mule.Scheduling;

using Microsoft.Extensions.DependencyInjection;

internal sealed class MuleTaskRegistry
{
    private readonly Dictionary<MuleTaskKey, MuleTaskDescriptor> _byKey = new();
    private readonly Dictionary<Type, MuleTaskDescriptor> _byType = new();
    private readonly List<MuleDefaultScheduleRegistration> _schedules = new();

    public IReadOnlyCollection<MuleDefaultScheduleRegistration> DefaultSchedules => _schedules;

    public IReadOnlyCollection<MuleTaskDescriptor> Tasks => _byKey.Values;

    public void Add(MuleTaskDescriptor descriptor)
    {
        ArgumentNullException.ThrowIfNull(descriptor);
        if (_byKey.TryGetValue(descriptor.Key, out var keyConflict) && keyConflict.TaskType != descriptor.TaskType)
            throw new InvalidOperationException($"Task key '{descriptor.Key}' is already registered for '{keyConflict.TaskType.FullName}'.");
        if (_byType.TryGetValue(descriptor.TaskType, out var typeConflict) && typeConflict.Key != descriptor.Key)
            throw new InvalidOperationException($"Task type '{descriptor.TaskType.FullName}' is already registered with key '{typeConflict.Key}'.");
        _byKey[descriptor.Key] = descriptor;
        _byType[descriptor.TaskType] = descriptor;
    }

    public void AddSchedule(MuleDefaultScheduleRegistration registration)
    {
        ArgumentNullException.ThrowIfNull(registration);
        if (_schedules.Any(x => x.Name == registration.Name))
            throw new InvalidOperationException($"A default schedule named '{registration.Name}' is already registered.");
        _schedules.Add(registration);
    }

    public MuleTaskDescriptor Get(Type taskType)
        => _byType.TryGetValue(taskType, out var descriptor)
            ? descriptor
            : throw new InvalidOperationException($"Task type '{taskType.FullName}' is not registered with Mule Scheduling.");

    public MuleTaskDescriptor Get(MuleTaskKey key)
        => _byKey.TryGetValue(key, out var descriptor)
            ? descriptor
            : throw new InvalidOperationException($"Task key '{key}' is not registered with Mule Scheduling.");
}

internal abstract class MuleTaskDescriptor
{
    protected MuleTaskDescriptor(MuleTaskKey key, Type taskType, Type requestType)
    {
        Key = key;
        TaskType = taskType;
        RequestType = requestType;
    }

    public MuleTaskKey Key { get; }

    public Type TaskType { get; }

    public Type RequestType { get; }

    public abstract ValueTask ExecuteAsync(
        MuleTaskInvocation invocation,
        IServiceProvider services,
        CancellationToken cancellationToken);
}

internal sealed class MuleTaskDescriptor<TTask> : MuleTaskDescriptor
    where TTask : class, IMuleTask
{
    public MuleTaskDescriptor() : base(TTask.Key, typeof(TTask), null) { }

    public override ValueTask ExecuteAsync(
        MuleTaskInvocation invocation,
        IServiceProvider services,
        CancellationToken cancellationToken)
    {
        var task = services.GetRequiredService<TTask>();
        var context = new MuleTaskContext(
            invocation.OccurrenceId,
            invocation.Name,
            Key,
            services,
            invocation.ScheduledOnUtc,
            invocation.ActionId);
        return task.ExecuteAsync(context, cancellationToken);
    }
}

internal sealed class MuleTaskDescriptor<TTask, TRequest> : MuleTaskDescriptor
    where TTask : class, IMuleTask<TRequest>
    where TRequest : notnull
{
    public MuleTaskDescriptor() : base(TTask.Key, typeof(TTask), typeof(TRequest)) { }

    public override ValueTask ExecuteAsync(
        MuleTaskInvocation invocation,
        IServiceProvider services,
        CancellationToken cancellationToken)
    {
        var serializer = services.GetRequiredService<IMuleSerializer>();
        var request = (TRequest)serializer.Deserialize(invocation.Request, typeof(TRequest));
        var task = services.GetRequiredService<TTask>();
        var context = new MuleTaskContext<TRequest>(
            invocation.OccurrenceId,
            invocation.Name,
            Key,
            services,
            invocation.ScheduledOnUtc,
            invocation.ActionId,
            request);
        return task.ExecuteAsync(context, cancellationToken);
    }
}

internal sealed record MuleDefaultScheduleRegistration(
    MuleTaskName Name,
    MuleTaskDescriptor Descriptor,
    Func<IServiceProvider, object> RequestFactory,
    Action<IServiceProvider, MuleTaskScheduleOptions> Configure,
    MuleScheduleSource Source = MuleScheduleSource.Registration);

internal sealed record MuleTaskInvocation(
    Ulid OccurrenceId,
    MuleTaskName Name,
    MuleTaskKey TaskKey,
    string Request,
    DateTimeOffset ScheduledOnUtc,
    Ulid ActionId);
