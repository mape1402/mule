using System.Diagnostics;
using Microsoft.EntityFrameworkCore;
using Mule;
using Mule.Configuration;
using Mule.ControlPlane;
using Mule.ControlPlane.Agent;
using Mule.EntityFrameworkCore;
using Mule.ExecutionPlans;
using Mule.ExecutionPlans.ControlPlane;
using Mule.Governance.ControlPlane;
using Mule.MultiTenancy;
using Mule.Results;
using Mule.Results.ControlPlane;
using Mule.Scheduling;
using Mule.Scheduling.ControlPlane;

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.AddFilter("Microsoft.EntityFrameworkCore.Database.Command", LogLevel.Warning);
var database = $"Data Source={Path.Combine(builder.Environment.ContentRootPath, "runtime-v4.db")}";
builder.Services.AddDbContext<RuntimeDbContext>(options => options.UseSqlite(database));
builder.Services.AddScoped<RemoteWorkService>();
builder.Services.AddMule(mule => mule
    .UseEntityFrameworkCore<RuntimeDbContext>()
    .UseResults(options => options.IncludePayloadInLifecycleEvents = true)
    .UseEntityFrameworkResults<RuntimeDbContext>()
    .UseExecutionPlans(options => options.RecoveryInterval = TimeSpan.FromSeconds(5))
    .UseEntityFrameworkExecutionPlans<RuntimeDbContext>()
    .Configure(options =>
    {
        options.MaxDegreeOfParallelism = 16;
        options.MaxAttempts = 1;
        options.CleanupMode = MuleCleanupMode.Disabled;
    })
    .UseGovernance(governance => governance.ConfigureDefault(policy =>
    {
        policy.AdaptiveConcurrency = true;
        policy.InitialConcurrency = 8;
        policy.MinimumConcurrency = 2;
        policy.MaximumConcurrency = 32;
        policy.IncreaseEverySuccesses = 10;
        policy.CircuitFailureThreshold = 5;
        policy.CircuitBreakDuration = TimeSpan.FromSeconds(10);
    }))
    .UseMultiTenancy()
    .For<RemoteWorkService, RemoteWork>(RuntimeActions.Process,
        (service, context, cancellationToken) => service.ProcessAsync(context, cancellationToken))
    .For<RemoteWorkService, RemoteWork>(RuntimeActions.Validate,
        (service, context, cancellationToken) => service.ValidateAsync(context, cancellationToken))
    .UseScheduling(scheduling => scheduling
        .Configure(options =>
        {
            options.Mode = MuleSchedulingMode.Scheduled;
            options.ScheduleBatchSize = 100;
            options.OccurrenceBatchSize = 500;
        })
        .AddTask<RemoteMaintenanceTask, RemoteMaintenanceRequest>()
        .UseEntityFrameworkCore<RuntimeDbContext>())
    .UseMultiTenantScheduling()
    .UseControlPlaneAgent(options =>
    {
        options.Identity = new ControlPlaneAgentIdentity
        {
            ServiceId = ServiceId.From("remote-runtime"),
            Environment = EnvironmentId.From("local"),
            InstanceId = InstanceId.From(Environment.MachineName),
            ApplicationVersion = "4.0.0",
            Capabilities = ["cancel", "replay", "grpc", "governance", "scheduling", "results", "execution-plans"]
        };
        options.BatchSize = 256;
        options.DispatchInterval = TimeSpan.FromSeconds(1);
        options.HeartbeatInterval = TimeSpan.FromSeconds(5);
    }, agent => agent
        .UseMuleGovernance()
        .UseMuleScheduling()
        .UseMuleResults()
        .UseMuleExecutionPlans()
        .UseEntityFrameworkCoreJournal<RuntimeDbContext>()
        .UseGrpcTransport(options => options.Address = new Uri("http://localhost:5088"))));
builder.Services.AddHostedService<DemoWorkProducer>();

using var host = builder.Build();
await using (var scope = host.Services.CreateAsyncScope())
{
    await scope.ServiceProvider.GetRequiredService<RuntimeDbContext>().Database.EnsureCreatedAsync();
    var scheduler = scope.ServiceProvider.GetRequiredService<IMuleTaskScheduler>();
    await scheduler.ScheduleAsync<RemoteMaintenanceTask, RemoteMaintenanceRequest>(
        MuleTaskName.From("remote.maintenance.frequent"),
        new RemoteMaintenanceRequest("central-demo", 100),
        options =>
        {
            options.Cron = "*/15 * * * * *";
            options.CronFormat = MuleCronFormat.IncludeSeconds;
            options.Lane = "maintenance";
            options.Tenant = TenantKey.From("tenant:central-demo");
            options.Resource = ResourceKey.From("remote-runtime");
            options.Overlap = MuleOverlapPolicy.Queue;
        });
}
await host.RunAsync();

public sealed class RuntimeDbContext(DbContextOptions<RuntimeDbContext> options) : DbContext(options);
public sealed record RemoteWork(string Reference, bool FailOnce = false);
public sealed record RemoteWorkProgress(string Reference, string Stage);
public sealed record RemoteWorkResult(string Reference, string Status);
public sealed record RemoteMaintenanceRequest(string Scope, int ItemCount);
public static class RuntimeActions
{
    public static readonly ActionKey Validate = ActionKey.From("remote.validate.v1");
    public static readonly ActionKey Process = ActionKey.From("remote.process.v1");
}

public static class RuntimePlans
{
    public static readonly ExecutionPlanKey Process = ExecutionPlanKey.From("remote.process-plan.v1");
}

public static class RuntimePlanSteps
{
    public static readonly ExecutionPlanStepKey Validate = ExecutionPlanStepKey.From("validate");
    public static readonly ExecutionPlanStepKey Process = ExecutionPlanStepKey.From("process");
}

public sealed class RemoteWorkService(IMuleTenantContextAccessor tenants)
{
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, byte> Failures = new();

    public async ValueTask ProcessAsync(MuleActionContext<RemoteWork> context, CancellationToken cancellationToken)
    {
        if (tenants.Current?.Tenant != context.Tenant)
            throw new InvalidOperationException("The remote action tenant was not restored.");
        await context.ReportProgressAsync(
            new RemoteWorkProgress(context.Payload.Reference, "processing"),
            options =>
            {
                options.Percent = 25;
                options.Message = "Processing remote work";
            },
            cancellationToken);
        await Task.Delay(Random.Shared.Next(200, 800), cancellationToken);
        if (context.Payload.FailOnce && Failures.TryAdd(context.Payload.Reference, 0))
            throw new InvalidOperationException($"Remote dependency rejected {context.Payload.Reference}.");
        await context.ReportProgressAsync(
            new RemoteWorkProgress(context.Payload.Reference, "completed"),
            options =>
            {
                options.Percent = 100;
                options.Message = "Remote work completed";
            },
            cancellationToken);
        await context.SetResultAsync(
            new RemoteWorkResult(context.Payload.Reference, "completed"),
            cancellationToken: cancellationToken);
    }

    public async ValueTask ValidateAsync(MuleActionContext<RemoteWork> context, CancellationToken cancellationToken)
    {
        if (tenants.Current?.Tenant != context.Tenant)
            throw new InvalidOperationException("The remote action tenant was not restored.");
        await Task.Delay(Random.Shared.Next(75, 175), cancellationToken);
    }
}

public sealed class RemoteMaintenanceTask(ILogger<RemoteMaintenanceTask> logger) : IMuleTask<RemoteMaintenanceRequest>
{
    public static MuleTaskKey Key => MuleTaskKey.From("remote.maintenance.v1");

    public async ValueTask ExecuteAsync(
        MuleTaskContext<RemoteMaintenanceRequest> context,
        CancellationToken cancellationToken)
    {
        await Task.Delay(Random.Shared.Next(150, 450), cancellationToken);
        logger.LogInformation(
            "Processed {ItemCount} maintenance items for {Scope}",
            context.Request.ItemCount,
            context.Request.Scope);
    }
}

public sealed class DemoWorkProducer(
    IServiceScopeFactory scopes,
    IMuleTenantContextAccessor tenants) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var iteration = 0;
        while (!stoppingToken.IsCancellationRequested)
        {
            iteration++;
            using var activity = new Activity("mule.sample.enqueue")
                .SetIdFormat(ActivityIdFormat.W3C)
                .Start();
            var reference = $"work-{Ulid.NewUlid()}";
            using var tenantScope = tenants.BeginScope(new MuleTenantContext(
                TenantKey.From(iteration % 2 == 0 ? "tenant:north" : "tenant:south"),
                ResourceKey.From("remote-runtime")));
            using var scope = scopes.CreateScope();
            await scope.ServiceProvider.GetRequiredService<IMuleClient>().EnqueueAsync(
                RuntimeActions.Process,
                new RemoteWork(reference, FailOnce: iteration % 6 == 0),
                options => options.CorrelationId = reference,
                stoppingToken);

            if (iteration % 5 == 0)
            {
                await scope.ServiceProvider.GetRequiredService<IMuleExecutionPlanClient>().StartAsync(
                    RuntimePlans.Process,
                    plan => plan
                        .Step(RuntimePlanSteps.Validate, RuntimeActions.Validate, new RemoteWork(reference))
                        .Step(
                            RuntimePlanSteps.Process,
                            RuntimeActions.Process,
                            new RemoteWork(reference),
                            dependsOn: RuntimePlanSteps.Validate),
                    options => options.CorrelationId = $"plan-{reference}",
                    stoppingToken);
            }

            await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
        }
    }
}
