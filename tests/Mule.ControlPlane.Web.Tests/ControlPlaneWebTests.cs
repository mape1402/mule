namespace Mule.ControlPlane.Web.Tests;

using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using System.Text.RegularExpressions;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Mule.ControlPlane.Server;
using Mule.ControlPlane.Storage.EntityFrameworkCore;
using Xunit;

public sealed partial class ControlPlaneWebTests
{
    [Fact]
    public async Task DashboardAndCatalogsRenderInsideTheZoorceShell()
    {
        await using var application = await CreateApplicationAsync();
        var client = application.GetTestClient();

        foreach (var path in new[] { "/operations", "/operations/actions", "/operations/agents", "/operations/commands" })
        {
            var response = await client.GetAsync(path);
            var html = await response.Content.ReadAsStringAsync();

            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Contains("Mule Operations", html);
            Assert.Contains("zoorce", html, StringComparison.OrdinalIgnoreCase);
            Assert.Contains("/_content/Mule.DurableActions.ControlPlane.Web/", html);
        }
    }

    [Fact]
    public async Task ActionEndpointReturnsFlatOperationalJson()
    {
        await using var application = await CreateApplicationAsync();
        var actionId = Ulid.NewUlid();
        await IngestActionAsync(application, actionId);

        var json = await application.GetTestClient().GetFromJsonAsync<JsonElement>("/operations/actions?handler=List");
        var item = json.GetProperty("items")[0];

        Assert.Equal(actionId.ToString(), item.GetProperty("actionId").GetString());
        Assert.Equal("billing", item.GetProperty("serviceId").GetString());
        Assert.Equal("test", item.GetProperty("environment").GetString());
        Assert.Equal("billing.capture", item.GetProperty("actionKey").GetString());
        Assert.Equal("Pending", item.GetProperty("status").GetString());
    }

    [Fact]
    public async Task DashboardAgentsAndCommandsReflectServerState()
    {
        await using var application = await CreateApplicationAsync();
        var identity = Identity();
        await using (var scope = application.Services.CreateAsyncScope())
        {
            var ingestion = scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>();
            await ingestion.RecordHeartbeatAsync(new ControlPlaneHeartbeat { Agent = identity, SentOnUtc = DateTimeOffset.UtcNow });
            await scope.ServiceProvider.GetRequiredService<IControlPlaneCommandService>().ScheduleAsync(Command(identity));
        }

        var client = application.GetTestClient();
        var dashboard = await client.GetFromJsonAsync<JsonElement>("/operations?handler=Snapshot");
        var agents = await client.GetFromJsonAsync<JsonElement>("/operations/agents?handler=List");
        var commands = await client.GetFromJsonAsync<JsonElement>("/operations/commands?handler=List");

        Assert.Equal(1, dashboard.GetProperty("connectedInstances").GetInt64());
        Assert.Equal("billing-1", agents.GetProperty("items")[0].GetProperty("instanceId").GetString());
        Assert.Equal("CancelAction", commands.GetProperty("items")[0].GetProperty("kind").GetString());
    }

    [Fact]
    public async Task CancelEndpointSchedulesACommandForTheOwningRuntime()
    {
        await using var application = await CreateApplicationAsync();
        var actionId = Ulid.NewUlid();
        await IngestActionAsync(application, actionId);
        var client = application.GetTestClient();
        var page = await client.GetAsync("/operations/actions");
        var html = await page.Content.ReadAsStringAsync();
        var token = AntiforgeryToken().Match(html).Groups[1].Value;
        var cookie = page.Headers.GetValues("Set-Cookie").Select(value => value.Split(';')[0])
            .First(value => value.Contains("Antiforgery", StringComparison.OrdinalIgnoreCase));
        using var request = new HttpRequestMessage(HttpMethod.Post, "/operations/actions?handler=Cancel")
        {
            Content = JsonContent.Create(new
            {
                ActionId = actionId.ToString(),
                ServiceId = "billing",
                Environment = "test",
                Reason = "functional test"
            })
        };
        request.Headers.Add("Cookie", cookie);
        request.Headers.Add("RequestVerificationToken", WebUtility.HtmlDecode(token));

        var response = await client.SendAsync(request);
        var command = await response.Content.ReadFromJsonAsync<JsonElement>();

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal((int)ControlPlaneCommandKind.CancelAction, command.GetProperty("kind").GetInt32());
        await using var scope = application.Services.CreateAsyncScope();
        var pending = await scope.ServiceProvider.GetRequiredService<IControlPlaneQueryService>().GetCommandsAsync();
        Assert.Contains(pending, item => item.Kind == ControlPlaneCommandKind.CancelAction && item.Message is null);
    }

    private static async Task<WebApplication> CreateApplicationAsync()
    {
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions { EnvironmentName = "Testing" });
        var databaseName = Guid.NewGuid().ToString();
        builder.WebHost.UseTestServer();
        builder.Services.AddMuleControlPlane(controlPlane => controlPlane
            .UseEntityFrameworkCore(options => options.UseInMemoryDatabase(databaseName))
            .UseWeb(options =>
            {
                options.RoutePrefix = "operations";
                options.ApplicationName = "Mule Operations";
                options.RequireAuthorization = false;
            }));
        var application = builder.Build();
        application.UseStaticFiles();
        application.MapMuleControlPlaneWeb();
        await application.StartAsync();
        await using var scope = application.Services.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<ControlPlaneDbContext>().Database.EnsureCreatedAsync();
        return application;
    }

    private static async Task IngestActionAsync(WebApplication application, Ulid actionId)
    {
        var identity = Identity();
        var value = new ControlPlaneEventEnvelope
        {
            EventId = Ulid.NewUlid(),
            Agent = identity,
            Sequence = 1,
            Kind = ControlPlaneEventKind.ActionCreated,
            PayloadType = ContractType.From("mule.action-created.v1"),
            OccurredOnUtc = DateTimeOffset.UtcNow,
            ActionId = actionId,
            ActionKey = ActionKey.From("billing.capture"),
            Lane = "payments"
        };
        await using var scope = application.Services.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>().IngestAsync(identity, [value]);
    }

    private static ControlPlaneAgentIdentity Identity() => new()
    {
        ServiceId = ServiceId.From("billing"),
        Environment = EnvironmentId.From("test"),
        InstanceId = InstanceId.From("billing-1"),
        ApplicationVersion = "3.0.0"
    };

    private static ControlPlaneCommandEnvelope Command(ControlPlaneAgentIdentity identity) => new()
    {
        CommandId = Ulid.NewUlid(),
        Kind = ControlPlaneCommandKind.CancelAction,
        ServiceId = identity.ServiceId,
        Environment = identity.Environment,
        PayloadType = ContractType.From("mule.cancel-action.v1"),
        CreatedOnUtc = DateTimeOffset.UtcNow,
        RequestedBy = "test"
    };

    [GeneratedRegex("name=\"__RequestVerificationToken\"[^>]*value=\"([^\"]+)\"")]
    private static partial Regex AntiforgeryToken();
}
