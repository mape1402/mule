namespace Mule.Scheduling;

using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

internal sealed class MuleSchedulingBuilder : IMuleSchedulingBuilder
{
    private readonly MuleTaskRegistry _registry;

    public MuleSchedulingBuilder(IServiceCollection services, MuleTaskRegistry registry)
    {
        Services = services ?? throw new ArgumentNullException(nameof(services));
        _registry = registry ?? throw new ArgumentNullException(nameof(registry));
    }

    public IServiceCollection Services { get; }

    public IMuleSchedulingBuilder Configure(Action<MuleSchedulingSettings> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        Services.Configure(configure);
        return this;
    }

    public IMuleSchedulingBuilder AddTasksFromAssembly(Assembly assembly)
    {
        ArgumentNullException.ThrowIfNull(assembly);
        foreach (var type in assembly.GetTypes().Where(x => x is { IsClass: true, IsAbstract: false }))
            AddDiscoveredTask(type);
        return this;
    }

    public IMuleSchedulingBuilder AddTasksFromAssemblyContaining<TMarker>()
        => AddTasksFromAssembly(typeof(TMarker).Assembly);

    public IMuleSchedulingBuilder AddTask<TTask>() where TTask : class, IMuleTask
    {
        Add(new MuleTaskDescriptor<TTask>());
        return this;
    }

    public IMuleSchedulingBuilder AddTask<TTask>(MuleTaskName name, Action<MuleTaskScheduleOptions> configure)
        where TTask : class, IMuleTask
    {
        ArgumentNullException.ThrowIfNull(configure);
        return AddTask<TTask>(name, (_, options) => configure(options));
    }

    public IMuleSchedulingBuilder AddTask<TTask>(MuleTaskName name, Action<IServiceProvider, MuleTaskScheduleOptions> configure)
        where TTask : class, IMuleTask
    {
        ArgumentNullException.ThrowIfNull(configure);
        var descriptor = new MuleTaskDescriptor<TTask>();
        Add(descriptor);
        _registry.AddSchedule(new(name, descriptor, null, configure));
        return this;
    }

    public IMuleSchedulingBuilder AddTask<TTask, TRequest>()
        where TTask : class, IMuleTask<TRequest>
        where TRequest : notnull
    {
        Add(new MuleTaskDescriptor<TTask, TRequest>());
        return this;
    }

    public IMuleSchedulingBuilder AddTask<TTask, TRequest>(
        MuleTaskName name,
        TRequest request,
        Action<MuleTaskScheduleOptions> configure)
        where TTask : class, IMuleTask<TRequest>
        where TRequest : notnull
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(configure);
        return AddTask<TTask, TRequest>(name, _ => request, (_, options) => configure(options));
    }

    public IMuleSchedulingBuilder AddTask<TTask, TRequest>(
        MuleTaskName name,
        Func<IServiceProvider, TRequest> requestFactory,
        Action<IServiceProvider, MuleTaskScheduleOptions> configure)
        where TTask : class, IMuleTask<TRequest>
        where TRequest : notnull
    {
        ArgumentNullException.ThrowIfNull(requestFactory);
        ArgumentNullException.ThrowIfNull(configure);
        var descriptor = new MuleTaskDescriptor<TTask, TRequest>();
        Add(descriptor);
        _registry.AddSchedule(new(name, descriptor, services => requestFactory(services), configure));
        return this;
    }

    private void Add(MuleTaskDescriptor descriptor)
    {
        _registry.Add(descriptor);
        Services.TryAddTransient(descriptor.TaskType);
    }

    private void AddDiscoveredTask(Type taskType)
    {
        var contracts = taskType.GetInterfaces().Where(IsTaskContract).ToArray();
        if (contracts.Length == 0) return;
        if (contracts.Length != 1)
            throw new InvalidOperationException($"Mule task type '{taskType.FullName}' must implement exactly one IMuleTask contract.");

        var requestType = contracts[0].IsGenericType ? contracts[0].GetGenericArguments()[0] : null;
        var descriptorType = requestType == null
            ? typeof(MuleTaskDescriptor<>).MakeGenericType(taskType)
            : typeof(MuleTaskDescriptor<,>).MakeGenericType(taskType, requestType);
        var descriptor = (MuleTaskDescriptor)Activator.CreateInstance(descriptorType);
        Add(descriptor);

        var attribute = taskType.GetCustomAttribute<MuleScheduleAttribute>();
        if (attribute == null) return;
        if (requestType != null)
            throw new InvalidOperationException($"Attributed task '{taskType.FullName}' requires a request. Register its default schedule explicitly.");

        _registry.AddSchedule(new(
            MuleTaskName.From(descriptor.Key.Value),
            descriptor,
            null,
            (_, options) => Copy(attribute, options),
            MuleScheduleSource.Attribute));
    }

    private static bool IsTaskContract(Type type)
        => type == typeof(IMuleTask)
           || type.IsGenericType && type.GetGenericTypeDefinition() == typeof(IMuleTask<>);

    private static void Copy(MuleScheduleAttribute source, MuleTaskScheduleOptions target)
    {
        target.Cron = source.Cron;
        target.CronFormat = source.CronFormat;
        target.TimeZone = source.TimeZone;
        target.Lane = source.Lane;
        target.Misfire = source.Misfire;
        target.Overlap = source.Overlap;
        target.Enabled = source.Enabled;
    }
}
