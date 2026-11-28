namespace Mule.Scheduling.Tests;

using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Mule.Configuration;
using Mule.Scheduling;

public sealed class SchedulingRegistrationTests
{
    [Fact]
    public void ExplicitRegistrationKeepsTypedDescriptorsAndBothConfigurationCallbacks()
    {
        var services = new ServiceCollection();
        services.AddSingleton(new ExternalScheduleOptions("0 3 * * *"));
        services.AddMule(mule => mule.UseScheduling(scheduling => scheduling
            .Configure(settings => settings.ScheduleBatchSize = 25)
            .AddTask<CleanupTask>(MuleTaskName.From("cleanup"), options => options.Cron = "0 2 * * *")
            .AddTask<StatementTask, StatementRequest>(
                MuleTaskName.From("statement"),
                provider => new StatementRequest(provider.GetRequiredService<ExternalScheduleOptions>().TenantId),
                (provider, options) => options.Cron = provider.GetRequiredService<ExternalScheduleOptions>().Cron)));

        using var provider = services.BuildServiceProvider();
        var registry = provider.GetRequiredService<MuleTaskRegistry>();
        var registrations = registry.DefaultSchedules.OrderBy(x => x.Name.Value).ToArray();

        Assert.Equal(2, registrations.Length);
        Assert.Equal(typeof(CleanupTask), registry.Get(CleanupTask.Key).TaskType);
        Assert.Equal(typeof(StatementRequest), registry.Get(typeof(StatementTask)).RequestType);
        var cleanupOptions = new MuleTaskScheduleOptions();
        registrations[0].Configure(provider, cleanupOptions);
        Assert.Equal("0 2 * * *", cleanupOptions.Cron);
        var statementOptions = new MuleTaskScheduleOptions();
        registrations[1].Configure(provider, statementOptions);
        Assert.Equal("0 3 * * *", statementOptions.Cron);
        Assert.Equal(ExternalScheduleOptions.DefaultTenantId, ((StatementRequest)registrations[1].RequestFactory(provider)).TenantId);
        Assert.Equal(registrations[0], registrations[0] with { });
        Assert.Equal(registrations[0].Name, (registrations[0] with { }).Name);
    }

    [Fact]
    public void AssemblyDiscoveryRegistersAttributedAndRuntimeOnlyTasks()
    {
        var services = new ServiceCollection();
        services.AddMule(mule => mule.UseScheduling(scheduling => scheduling
            .AddTasksFromAssemblyContaining<AttributedCleanupTask>()));

        using var provider = services.BuildServiceProvider();
        var registry = provider.GetRequiredService<MuleTaskRegistry>();
        var attributed = Assert.Single(registry.DefaultSchedules, x => x.Descriptor.TaskType == typeof(AttributedCleanupTask));
        var options = new MuleTaskScheduleOptions();
        attributed.Configure(provider, options);

        Assert.Equal(AttributedCleanupTask.Key.Value, attributed.Name.Value);
        Assert.Equal("0 4 * * *", options.Cron);
        Assert.Equal("America/Mexico_City", options.TimeZone);
        Assert.Equal(typeof(StatementRequest), registry.Get(StatementTask.Key).RequestType);
    }

    [Fact]
    public async Task CachedDescriptorsActivateTasksAndDeserializeRequests()
    {
        var services = new ServiceCollection();
        var executions = new ExecutionSink();
        services.AddSingleton(executions);
        services.AddMule(mule => mule.UseScheduling(scheduling => scheduling
            .AddTask<CleanupTask>()
            .AddTask<StatementTask, StatementRequest>()));

        using var provider = services.BuildServiceProvider();
        var registry = provider.GetRequiredService<MuleTaskRegistry>();
        var serializer = provider.GetRequiredService<IMuleSerializer>();
        var occurrenceId = Ulid.NewUlid();
        var actionId = Ulid.NewUlid();
        var scheduled = DateTimeOffset.UtcNow;

        await registry.Get(typeof(CleanupTask)).ExecuteAsync(
            new(occurrenceId, MuleTaskName.From("cleanup-now"), CleanupTask.Key, null, scheduled, actionId),
            provider,
            default);
        await registry.Get(typeof(StatementTask)).ExecuteAsync(
            new(occurrenceId, MuleTaskName.From("statement-now"), StatementTask.Key,
                serializer.Serialize(new StatementRequest(ExternalScheduleOptions.DefaultTenantId)), scheduled, actionId),
            provider,
            default);

        var invocation = new MuleTaskInvocation(
            occurrenceId,
            MuleTaskName.From("clone"),
            CleanupTask.Key,
            null,
            scheduled,
            actionId);
        Assert.Equal(invocation, invocation with { });
        Assert.Equal(MuleTaskName.From("clone"), invocation.Name);
        Assert.Equal(CleanupTask.Key, invocation.TaskKey);

        Assert.Equal(2, executions.Contexts.Count);
        Assert.Equal(ExternalScheduleOptions.DefaultTenantId, executions.Requests.Single().TenantId);
    }

    [Fact]
    public void RegistryRejectsConflictingKeysTypesAndNames()
    {
        var services = new ServiceCollection();
        var registry = new MuleTaskRegistry();
        var builder = new MuleSchedulingBuilder(services, registry);
        builder.AddTask<CleanupTask>();

        Assert.Throws<InvalidOperationException>(() => registry.Add(new ConflictingDescriptor()));
        Assert.Throws<InvalidOperationException>(() => registry.Add(new TypeConflictingDescriptor()));
        Assert.Single(registry.Tasks);
        registry.AddSchedule(new(MuleTaskName.From("unique"), registry.Get(CleanupTask.Key), null, (_, _) => { }));
        Assert.Throws<InvalidOperationException>(() => registry.AddSchedule(new(
            MuleTaskName.From("unique"), registry.Get(CleanupTask.Key), null, (_, _) => { })));
        Assert.Throws<InvalidOperationException>(() => registry.Get(typeof(string)));
        Assert.Throws<InvalidOperationException>(() => registry.Get(MuleTaskKey.From("missing.v1")));
    }

    [Fact]
    public void RequestDefaultScheduleOverloadCapturesRequestAndValidatesArguments()
    {
        var services = new ServiceCollection();
        var registry = new MuleTaskRegistry();
        var builder = new MuleSchedulingBuilder(services, registry);
        var request = new StatementRequest(ExternalScheduleOptions.DefaultTenantId);

        builder.AddTask<StatementTask, StatementRequest>(
            MuleTaskName.From("statement.direct"), request, options => options.Cron = "0 5 * * *");

        var registration = Assert.Single(registry.DefaultSchedules);
        Assert.Same(request, registration.RequestFactory(services.BuildServiceProvider()));
        var options = new MuleTaskScheduleOptions();
        registration.Configure(null, options);
        Assert.Equal("0 5 * * *", options.Cron);
        Assert.Throws<ArgumentNullException>(() => builder.AddTask<StatementTask, StatementRequest>(
            MuleTaskName.From("statement.null"), null, _ => { }));
        Assert.Throws<ArgumentNullException>(() => builder.AddTask<StatementTask, StatementRequest>(
            MuleTaskName.From("statement.configure"), request, (Action<MuleTaskScheduleOptions>)null));
    }

    [Fact]
    public void DiscoveryRejectsAmbiguousAndAttributedRequestTasks()
    {
        var builder = new MuleSchedulingBuilder(new ServiceCollection(), new MuleTaskRegistry());

        var ambiguous = Assert.Throws<TargetInvocationException>(() => InvokeDiscovery(builder, typeof(AmbiguousTask)));
        var attributed = Assert.Throws<TargetInvocationException>(() => InvokeDiscovery(builder, typeof(AttributedRequestTask)));

        Assert.IsType<InvalidOperationException>(ambiguous.InnerException);
        Assert.IsType<InvalidOperationException>(attributed.InnerException);
    }

    private static void InvokeDiscovery(MuleSchedulingBuilder builder, Type taskType)
        => typeof(MuleSchedulingBuilder)
            .GetMethod("AddDiscoveredTask", BindingFlags.Instance | BindingFlags.NonPublic)!
            .Invoke(builder, [taskType]);

    [MuleSchedule("0 4 * * *", TimeZone = "America/Mexico_City")]
    private sealed class AttributedCleanupTask : IMuleTask
    {
        public static MuleTaskKey Key => MuleTaskKey.From("tests.attributed-cleanup.v1");

        public ValueTask ExecuteAsync(MuleTaskContext context, CancellationToken cancellationToken) => ValueTask.CompletedTask;
    }

    private sealed class CleanupTask(ExecutionSink sink) : IMuleTask
    {
        public static MuleTaskKey Key => MuleTaskKey.From("tests.cleanup.v1");

        public ValueTask ExecuteAsync(MuleTaskContext context, CancellationToken cancellationToken)
        {
            sink.Contexts.Add(context);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class StatementTask(ExecutionSink sink) : IMuleTask<StatementRequest>
    {
        public static MuleTaskKey Key => MuleTaskKey.From("tests.statement.v1");

        public ValueTask ExecuteAsync(MuleTaskContext<StatementRequest> context, CancellationToken cancellationToken)
        {
            sink.Contexts.Add(context);
            sink.Requests.Add(context.Request);
            return ValueTask.CompletedTask;
        }
    }

    private abstract class AmbiguousTask : IMuleTask, IMuleTask<StatementRequest>
    {
        public static MuleTaskKey Key => MuleTaskKey.From("tests.ambiguous.v1");
        public abstract ValueTask ExecuteAsync(MuleTaskContext context, CancellationToken cancellationToken);
        public abstract ValueTask ExecuteAsync(MuleTaskContext<StatementRequest> context, CancellationToken cancellationToken);
    }

    [MuleSchedule("0 1 * * *")]
    private abstract class AttributedRequestTask : IMuleTask<StatementRequest>
    {
        public static MuleTaskKey Key => MuleTaskKey.From("tests.attributed-request.v1");
        public abstract ValueTask ExecuteAsync(MuleTaskContext<StatementRequest> context, CancellationToken cancellationToken);
    }

    private sealed class ConflictingDescriptor() : MuleTaskDescriptor(CleanupTask.Key, typeof(string), null)
    {
        public override ValueTask ExecuteAsync(MuleTaskInvocation invocation, IServiceProvider services, CancellationToken cancellationToken)
            => ValueTask.CompletedTask;
    }

    private sealed class TypeConflictingDescriptor()
        : MuleTaskDescriptor(MuleTaskKey.From("tests.cleanup.other.v1"), typeof(CleanupTask), null)
    {
        public override ValueTask ExecuteAsync(MuleTaskInvocation invocation, IServiceProvider services, CancellationToken cancellationToken)
            => ValueTask.CompletedTask;
    }

    private sealed record StatementRequest(Guid TenantId);

    private sealed record ExternalScheduleOptions(string Cron)
    {
        public static readonly Guid DefaultTenantId = Guid.Parse("8de2a765-8c1c-48df-b71e-bcf94da69f27");

        public Guid TenantId { get; init; } = DefaultTenantId;
    }

    private sealed class ExecutionSink
    {
        public List<MuleTaskContext> Contexts { get; } = [];

        public List<StatementRequest> Requests { get; } = [];
    }
}
