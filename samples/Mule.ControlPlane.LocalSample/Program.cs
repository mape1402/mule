using Microsoft.EntityFrameworkCore;
using Mule;
using Mule.Configuration;
using Mule.ControlPlane;
using Mule.ControlPlane.Agent;
using Mule.ControlPlane.Server;
using Mule.ControlPlane.Storage.EntityFrameworkCore;
using Mule.EntityFrameworkCore;

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.UseStaticWebAssets();
builder.Logging.AddFilter("Microsoft.EntityFrameworkCore.Database.Command", LogLevel.Warning);
var data = Path.Combine(builder.Environment.ContentRootPath, ".data");
Directory.CreateDirectory(data);
var runtimeDatabase = $"Data Source={Path.Combine(data, "runtime.db")}";
var controlPlaneDatabase = $"Data Source={Path.Combine(data, "control-plane.db")}";

builder.Services.AddDbContext<SampleRuntimeDbContext>(options => options.UseSqlite(runtimeDatabase));
builder.Services.AddMuleControlPlane(controlPlane => controlPlane
    .Configure(options =>
    {
        options.CommandLeaseDuration = TimeSpan.FromSeconds(30);
        options.AgentOfflineAfter = TimeSpan.FromSeconds(20);
    })
    .UseEntityFrameworkCore(options => options.UseSqlite(controlPlaneDatabase))
    .UseWeb(options =>
    {
        options.ApplicationName = "Mule Local Operations";
        options.RoutePrefix = "operations";
        options.RequireAuthorization = false;
    }));
builder.Services.AddScoped<PaymentService>();
builder.Services.AddMule(mule => mule
    .UseEntityFrameworkCore<SampleRuntimeDbContext>()
    .Configure(options =>
    {
        options.MaxDegreeOfParallelism = 16;
        options.CleanupMode = MuleCleanupMode.Disabled;
    })
    .For<PaymentService, CapturePayment>(SampleActions.CapturePayment,
        (service, context, cancellationToken) => service.CaptureAsync(context, cancellationToken))
    .UseControlPlaneAgent(options =>
    {
        options.Identity = new ControlPlaneAgentIdentity
        {
            ServiceId = ServiceId.From("payments-api"),
            Environment = EnvironmentId.From("local"),
            InstanceId = InstanceId.From(Environment.MachineName),
            ApplicationVersion = "3.0.0",
            Capabilities = ["cancel", "replay", "local-transport"]
        };
        options.BatchSize = 256;
        options.DispatchInterval = TimeSpan.FromSeconds(1);
        options.HeartbeatInterval = TimeSpan.FromSeconds(5);
    }, agent => agent
        .UseEntityFrameworkCoreJournal<SampleRuntimeDbContext>()
        .UseLocalTransport()));

var app = builder.Build();
await using (var scope = app.Services.CreateAsyncScope())
{
    await scope.ServiceProvider.GetRequiredService<SampleRuntimeDbContext>().Database.EnsureCreatedAsync();
    await scope.ServiceProvider.GetRequiredService<ControlPlaneDbContext>().Database.EnsureCreatedAsync();
}

app.UseStaticFiles();
app.MapMuleControlPlaneWeb();
app.MapGet("/", () => Results.Redirect("/operations"));
app.MapPost("/sample/enqueue", async (int? count, IMuleClient mule, CancellationToken cancellationToken) =>
{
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

await app.RunAsync();

public sealed class SampleRuntimeDbContext(DbContextOptions<SampleRuntimeDbContext> options) : DbContext(options);

public sealed record CapturePayment(string OrderId, decimal Amount);

public static class SampleActions
{
    public static readonly ActionKey CapturePayment = ActionKey.From("payments.capture.v1");
}

public sealed class PaymentService
{
    public async ValueTask CaptureAsync(MuleActionContext<CapturePayment> context, CancellationToken cancellationToken)
    {
        await Task.Delay(Random.Shared.Next(150, 650), cancellationToken);
        if (Random.Shared.Next(0, 20) == 0)
            throw new InvalidOperationException($"The payment gateway rejected {context.Payload.OrderId}.");
    }
}
