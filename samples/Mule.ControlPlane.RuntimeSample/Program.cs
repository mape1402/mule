using System.Diagnostics;
using Microsoft.EntityFrameworkCore;
using Mule;
using Mule.Configuration;
using Mule.ControlPlane;
using Mule.ControlPlane.Agent;
using Mule.EntityFrameworkCore;

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.AddFilter("Microsoft.EntityFrameworkCore.Database.Command", LogLevel.Warning);
var database = $"Data Source={Path.Combine(builder.Environment.ContentRootPath, "runtime.db")}";
builder.Services.AddDbContext<RuntimeDbContext>(options => options.UseSqlite(database));
builder.Services.AddScoped<RemoteWorkService>();
builder.Services.AddMule(mule => mule
    .UseEntityFrameworkCore<RuntimeDbContext>()
    .For<RemoteWorkService, RemoteWork>(RuntimeActions.Process,
        (service, context, cancellationToken) => service.ProcessAsync(context, cancellationToken))
    .UseControlPlaneAgent(options =>
    {
        options.Identity = new ControlPlaneAgentIdentity
        {
            ServiceId = ServiceId.From("remote-runtime"),
            Environment = EnvironmentId.From("local"),
            InstanceId = InstanceId.From(Environment.MachineName),
            ApplicationVersion = "3.0.0",
            Capabilities = ["cancel", "replay", "grpc"]
        };
        options.BatchSize = 256;
        options.DispatchInterval = TimeSpan.FromSeconds(1);
        options.HeartbeatInterval = TimeSpan.FromSeconds(5);
    }, agent => agent
        .UseEntityFrameworkCoreJournal<RuntimeDbContext>()
        .UseGrpcTransport(options => options.Address = new Uri("http://localhost:5088"))));
builder.Services.AddHostedService<DemoWorkProducer>();

using var host = builder.Build();
await using (var scope = host.Services.CreateAsyncScope())
    await scope.ServiceProvider.GetRequiredService<RuntimeDbContext>().Database.EnsureCreatedAsync();
await host.RunAsync();

public sealed class RuntimeDbContext(DbContextOptions<RuntimeDbContext> options) : DbContext(options);
public sealed record RemoteWork(string Reference);
public static class RuntimeActions
{
    public static readonly ActionKey Process = ActionKey.From("remote.process.v1");
}

public sealed class RemoteWorkService
{
    public async ValueTask ProcessAsync(MuleActionContext<RemoteWork> context, CancellationToken cancellationToken)
        => await Task.Delay(Random.Shared.Next(200, 800), cancellationToken);
}

public sealed class DemoWorkProducer(IServiceScopeFactory scopes) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            using var activity = new Activity("mule.sample.enqueue")
                .SetIdFormat(ActivityIdFormat.W3C)
                .Start();
            var reference = $"work-{Ulid.NewUlid()}";
            using var scope = scopes.CreateScope();
            await scope.ServiceProvider.GetRequiredService<IMuleClient>().EnqueueAsync(
                RuntimeActions.Process,
                new RemoteWork(reference),
                options => options.CorrelationId = reference,
                stoppingToken);
            await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
        }
    }
}
