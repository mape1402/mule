using Microsoft.EntityFrameworkCore;
using Mule;
using Mule.Configuration;
using Mule.ControlPlane;
using Mule.ControlPlane.Agent;
using Mule.ControlPlane.Server;
using Mule.ControlPlane.Storage.EntityFrameworkCore;
using Mule.EntityFrameworkCore;
using Mule.ExecutionPlans;
using Mule.ExecutionPlans.ControlPlane;
using Mule.Governance.ControlPlane;
using Mule.MultiTenancy;
using Mule.Results;
using Mule.Results.ControlPlane;
using Mule.Scheduling;
using Mule.Scheduling.ControlPlane;

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.UseStaticWebAssets();
builder.Logging.AddFilter("Microsoft.EntityFrameworkCore.Database.Command", LogLevel.Warning);
var data = Path.Combine(builder.Environment.ContentRootPath, ".data");
Directory.CreateDirectory(data);
var runtimeDatabase = builder.Configuration.GetConnectionString("Runtime")
    ?? $"Data Source={Path.Combine(data, "runtime.db")}";
var controlPlaneDatabase = builder.Configuration.GetConnectionString("ControlPlane")
    ?? $"Data Source={Path.Combine(data, "control-plane.db")}";

builder.Services.AddDbContext<SampleRuntimeDbContext>(options => options.UseSqlite(runtimeDatabase));
builder.Services.AddMuleControlPlane(controlPlane => controlPlane
    .Configure(options =>
    {
        options.CommandLeaseDuration = TimeSpan.FromSeconds(30);
        options.AgentOfflineAfter = TimeSpan.FromSeconds(20);
    })
    .UseEntityFrameworkCore(options => options.UseSqlite(controlPlaneDatabase))
    .UseMuleGovernance()
    .UseMuleRecoveryWorkbench()
    .UseMuleScheduling()
    .UseMuleResults()
    .UseMuleExecutionPlans()
    .UseWeb(options =>
    {
        options.ApplicationName = "Mule Local Operations";
        options.RoutePrefix = "operations";
        options.RequireAuthorization = false;
    })
    .UseMuleSchedulingWeb()
    .UseMuleGovernanceWeb()
    .UseMuleRecoveryWorkbenchWeb()
    .UseMuleResultsWeb()
    .UseMuleExecutionPlansWeb());
builder.Services.AddScoped<PaymentService>();
builder.Services.AddMule(mule => mule
    .UseEntityFrameworkCore<SampleRuntimeDbContext>()
    .UseResults(options =>
    {
        options.IncludePayloadInLifecycleEvents = true;
        options.MaximumLifecyclePayloadLength = 64 * 1024;
    })
    .UseEntityFrameworkResults<SampleRuntimeDbContext>()
    .UseExecutionPlans(options =>
    {
        options.DispatchBatchSize = 100;
        options.DispatchLockDuration = TimeSpan.FromMinutes(1);
        options.RecoveryInterval = TimeSpan.FromSeconds(15);
    })
    .UseEntityFrameworkExecutionPlans<SampleRuntimeDbContext>()
    .Configure(options =>
    {
        options.MaxDegreeOfParallelism = 16;
        options.MaxAttempts = 1;
        options.CleanupMode = MuleCleanupMode.Disabled;
    })
    .UseGovernance(governance => governance
        .ConfigureDefault(policy =>
        {
            policy.AdaptiveConcurrency = true;
            policy.InitialConcurrency = 8;
            policy.MinimumConcurrency = 2;
            policy.MaximumConcurrency = 32;
            policy.IncreaseEverySuccesses = 10;
            policy.CircuitFailureThreshold = 5;
            policy.CircuitBreakDuration = TimeSpan.FromSeconds(10);
        })
        .ForLane("payments", policy =>
        {
            policy.MaxConcurrency = 6;
            policy.CapacityRetryDelay = TimeSpan.FromMilliseconds(150);
        }))
    .UsePayloads(payloads => payloads.For<CapturePayment>(
        SampleActions.CapturePayment,
        schema => schema.Contract("payments.capture").CurrentVersion(1)))
    .UseOpenTelemetry()
    .UseMultiTenancy()
    .For<PaymentService, CapturePayment>(SampleActions.CapturePayment,
        (service, context, cancellationToken) => service.CaptureAsync(context, cancellationToken))
    .For<PaymentService, CapturePayment>(SampleActions.ValidatePayment,
        (service, context, cancellationToken) => service.ValidateAsync(context, cancellationToken))
    .UseScheduling(scheduling => scheduling
        .Configure(options =>
        {
            options.Mode = MuleSchedulingMode.Scheduled;
            options.ScheduleBatchSize = 100;
            options.OccurrenceBatchSize = 500;
        })
        .AddTask<SettlementTask, SettlementRequest>()
        .UseEntityFrameworkCore<SampleRuntimeDbContext>())
    .UseMultiTenantScheduling()
    .UseControlPlaneAgent(options =>
    {
        options.Identity = new ControlPlaneAgentIdentity
        {
            ServiceId = ServiceId.From("payments-api"),
            Environment = EnvironmentId.From("local"),
            InstanceId = InstanceId.From(Environment.MachineName),
            ApplicationVersion = "4.0.0",
            Capabilities = ["cancel", "replay", "local-transport"]
        };
        options.BatchSize = 256;
        options.DispatchInterval = TimeSpan.FromSeconds(1);
        options.HeartbeatInterval = TimeSpan.FromSeconds(5);
    }, agent => agent
        .UseMuleGovernance()
        .UseMuleScheduling()
        .UseMuleResults()
        .UseMuleExecutionPlans()
        .UseEntityFrameworkCoreJournal<SampleRuntimeDbContext>()
        .UseLocalTransport()));

var app = builder.Build();
await using (var scope = app.Services.CreateAsyncScope())
{
    await scope.ServiceProvider.GetRequiredService<SampleRuntimeDbContext>().Database.EnsureCreatedAsync();
    await scope.ServiceProvider.GetRequiredService<ControlPlaneDbContext>().Database.EnsureCreatedAsync();
    var scheduler = scope.ServiceProvider.GetRequiredService<IMuleTaskScheduler>();
    await scheduler.ScheduleAsync<SettlementTask, SettlementRequest>(
        MuleTaskName.From("payments.settlement.frequent"),
        new SettlementRequest("MXN", 250),
        options =>
        {
            options.Cron = "*/15 * * * * *";
            options.CronFormat = MuleCronFormat.IncludeSeconds;
            options.Lane = "settlements";
            options.Tenant = TenantKey.From("tenant:north");
            options.Resource = ResourceKey.From("settlements");
            options.Overlap = MuleOverlapPolicy.Queue;
        });
}

app.UseStaticFiles();
app.MapMuleControlPlaneWeb();
app.MapGet("/", () => Results.Redirect("/operations"));
app.MapPost("/sample/enqueue", async (int? count, IMuleClient mule, IMuleTenantContextAccessor tenants, CancellationToken cancellationToken, string tenant = null) =>
{
    using var tenantScope = tenants.BeginScope(new MuleTenantContext(
        TenantKey.From(string.IsNullOrWhiteSpace(tenant) ? "tenant:north" : tenant),
        ResourceKey.From("payments")));
    var total = Math.Clamp(count ?? 25, 1, 1000);
    var intents = Enumerable.Range(1, total).Select(index => MuleIntent.For(
        SampleActions.CapturePayment,
        new CapturePayment($"order-{DateTimeOffset.UtcNow:HHmmss}-{index}", Random.Shared.Next(100, 5000)),
        options =>
        {
            options.Lane = index % 5 == 0 ? "priority" : "payments";
            options.CorrelationId = $"batch-{DateTimeOffset.UtcNow:yyyyMMddHHmmss}";
        }));
    var ids = await mule.EnqueueManyAsync(intents, cancellationToken);
    return Results.Accepted(value: new { Count = ids.Count, ActionIds = ids });
});
app.MapPost("/sample/scheduling/enqueue", async (IMuleTaskScheduler scheduler, IMuleTenantContextAccessor tenants, CancellationToken cancellationToken, string tenant = null) =>
{
    using var tenantScope = tenants.BeginScope(new MuleTenantContext(
        TenantKey.From(string.IsNullOrWhiteSpace(tenant) ? "tenant:north" : tenant),
        ResourceKey.From("settlements")));
    var receipt = await scheduler.EnqueueAsync<SettlementTask, SettlementRequest>(
        MuleTaskName.From($"payments.settlement.manual.{Ulid.NewUlid()}"),
        new SettlementRequest("USD", Random.Shared.Next(10, 150)),
        options =>
        {
            options.Lane = "settlements";
            options.CorrelationId = $"settlement-{Ulid.NewUlid()}";
        },
        cancellationToken);
    return Results.Accepted(value: receipt);
});
app.MapPost("/sample/enqueue-failure", async (IMuleClient mule, IMuleTenantContextAccessor tenants, CancellationToken cancellationToken, string tenant = null) =>
{
    using var tenantScope = tenants.BeginScope(new MuleTenantContext(
        TenantKey.From(string.IsNullOrWhiteSpace(tenant) ? "tenant:north" : tenant),
        ResourceKey.From("payments")));
    var actionId = await mule.EnqueueAsync(
        SampleActions.CapturePayment,
        new CapturePayment($"failure-{Ulid.NewUlid()}", 999, Fail: true),
        options =>
        {
            options.Lane = "payments";
            options.CorrelationId = $"recovery-demo-{Ulid.NewUlid()}";
        },
        cancellationToken);
    return Results.Accepted(value: new { ActionId = actionId });
});
app.MapGet("/sample/results/{actionId}", async (string actionId, IMuleResultsStorage storage, CancellationToken cancellationToken) =>
{
    if (!Ulid.TryParse(actionId, out var id)) return Results.BadRequest(new { Error = "Invalid action ID." });
    return Results.Ok(new
    {
        ActionId = id,
        Result = await storage.GetResultAsync(id, cancellationToken),
        Progress = await storage.GetProgressAsync(id, cancellationToken)
    });
});
app.MapPost("/sample/plans/start", async (
    IMuleExecutionPlanClient plans,
    IMuleTenantContextAccessor tenants,
    CancellationToken cancellationToken,
    string tenant = null) =>
{
    var tenantKey = TenantKey.From(string.IsNullOrWhiteSpace(tenant) ? "tenant:north" : tenant);
    var orderId = $"plan-order-{Ulid.NewUlid()}";
    var resource = ResourceKey.From(orderId);
    using var tenantScope = tenants.BeginScope(new MuleTenantContext(tenantKey, resource));
    var request = new CapturePayment(orderId, Random.Shared.Next(100, 5000));
    var planId = await plans.StartAsync(
        SampleExecutionPlans.Payment,
        plan => plan
            .Step(SamplePlanSteps.Validate, SampleActions.ValidatePayment, request, options => options.Lane = "payments")
            .Step(SamplePlanSteps.Capture, SampleActions.CapturePayment, request,
                options => options.Lane = "payments", SamplePlanSteps.Validate),
        options =>
        {
            options.CorrelationId = $"payment-plan-{Ulid.NewUlid()}";
            options.Tenant = tenantKey;
            options.Resource = resource;
        },
        cancellationToken);
    return Results.Accepted(value: new { PlanId = planId, OrderId = orderId });
});

await app.RunAsync();

public sealed class SampleRuntimeDbContext(DbContextOptions<SampleRuntimeDbContext> options) : DbContext(options);

public sealed record CapturePayment(string OrderId, decimal Amount, bool Fail = false);
public sealed record CapturePaymentProgress(string OrderId, string Stage);
public sealed record CapturePaymentResult(string OrderId, decimal Amount, string Status);
public sealed record SettlementRequest(string Currency, int AccountCount);

public static class SampleActions
{
    public static readonly ActionKey ValidatePayment = ActionKey.From("payments.validate.v1");
    public static readonly ActionKey CapturePayment = ActionKey.From("payments.capture.v1");
}

public static class SampleExecutionPlans
{
    public static readonly ExecutionPlanKey Payment = ExecutionPlanKey.From("payments.process.v1");
}

public static class SamplePlanSteps
{
    public static readonly ExecutionPlanStepKey Validate = ExecutionPlanStepKey.From("validate");
    public static readonly ExecutionPlanStepKey Capture = ExecutionPlanStepKey.From("capture");
}

public sealed class PaymentService(IMuleTenantContextAccessor tenants)
{
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, byte> DemoFailures = new();

    public async ValueTask CaptureAsync(MuleActionContext<CapturePayment> context, CancellationToken cancellationToken)
    {
        if (tenants.Current?.Tenant != context.Tenant)
            throw new InvalidOperationException("The action tenant was not restored in the handler scope.");
        await context.ReportProgressAsync(
            new CapturePaymentProgress(context.Payload.OrderId, "validating"),
            options =>
            {
                options.Percent = 20;
                options.Message = "Validating payment";
            },
            cancellationToken);
        await Task.Delay(Random.Shared.Next(150, 650), cancellationToken);
        var shouldFail = context.Payload.Fail
            ? DemoFailures.TryAdd(context.Payload.OrderId, 0)
            : false;
        if (shouldFail)
            throw new InvalidOperationException($"The payment gateway rejected {context.Payload.OrderId}.");
        await context.ReportProgressAsync(
            new CapturePaymentProgress(context.Payload.OrderId, "captured"),
            options =>
            {
                options.Percent = 100;
                options.Message = "Payment captured";
            },
            cancellationToken);
        await context.SetResultAsync(
            new CapturePaymentResult(context.Payload.OrderId, context.Payload.Amount, "captured"),
            cancellationToken: cancellationToken);
    }

    public async ValueTask ValidateAsync(
        MuleActionContext<CapturePayment> context,
        CancellationToken cancellationToken)
    {
        if (tenants.Current?.Tenant != context.Tenant)
            throw new InvalidOperationException("The action tenant was not restored in the handler scope.");
        await Task.Delay(Random.Shared.Next(80, 180), cancellationToken);
        if (context.Payload.Amount <= 0)
            throw new InvalidOperationException($"Payment {context.Payload.OrderId} has an invalid amount.");
    }
}

public sealed class SettlementTask(ILogger<SettlementTask> logger) : IMuleTask<SettlementRequest>
{
    public static MuleTaskKey Key => MuleTaskKey.From("payments.settlement.v1");

    public async ValueTask ExecuteAsync(
        MuleTaskContext<SettlementRequest> context,
        CancellationToken cancellationToken)
    {
        await Task.Delay(Random.Shared.Next(180, 520), cancellationToken);
        if (Random.Shared.Next(0, 10) == 0)
            throw new InvalidOperationException($"Settlement provider rejected {context.Request.Currency} batch.");
        logger.LogInformation(
            "Settled {AccountCount} {Currency} accounts for {TaskName}",
            context.Request.AccountCount,
            context.Request.Currency,
            context.Name);
    }
}
