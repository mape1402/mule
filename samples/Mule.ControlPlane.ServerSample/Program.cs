using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.EntityFrameworkCore;
using Mule.ControlPlane.Agent;
using Mule.ControlPlane.Server;
using Mule.ControlPlane.Storage.EntityFrameworkCore;
using Mule.ExecutionPlans.ControlPlane;
using Mule.Governance.ControlPlane;
using Mule.Results.ControlPlane;
using Mule.Scheduling.ControlPlane;

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.UseStaticWebAssets();
builder.Logging.AddFilter("Microsoft.EntityFrameworkCore.Database.Command", LogLevel.Warning);
builder.WebHost.ConfigureKestrel(server =>
{
    server.ListenLocalhost(5088, endpoint => endpoint.Protocols = HttpProtocols.Http2);
    server.ListenLocalhost(5089, endpoint => endpoint.Protocols = HttpProtocols.Http1);
});
var database = $"Data Source={Path.Combine(builder.Environment.ContentRootPath, "control-plane-v4.db")}";
builder.Services.AddMuleControlPlane(controlPlane => controlPlane
    .UseEntityFrameworkCore(options => options.UseSqlite(database))
    .UseGrpcServer()
    .UseMuleGovernance()
    .UseMuleRecoveryWorkbench()
    .UseMuleScheduling()
    .UseMuleResults()
    .UseMuleExecutionPlans()
    .UseWeb(options =>
    {
        options.ApplicationName = "Mule Central Operations";
        options.RoutePrefix = "operations";
        options.RequireAuthorization = false;
    })
    .UseMuleGovernanceWeb()
    .UseMuleRecoveryWorkbenchWeb()
    .UseMuleSchedulingWeb()
    .UseMuleResultsWeb()
    .UseMuleExecutionPlansWeb());

var app = builder.Build();
await using (var scope = app.Services.CreateAsyncScope())
    await scope.ServiceProvider.GetRequiredService<ControlPlaneDbContext>().Database.EnsureCreatedAsync();
app.UseStaticFiles();
app.MapMuleControlPlaneGrpc();
app.MapMuleControlPlaneWeb();
app.MapGet("/", () => Results.Redirect("/operations"));
await app.RunAsync();
