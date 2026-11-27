namespace Mule.Scheduling.ControlPlane.Web.Tests;

using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using System.Text.RegularExpressions;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Mule.ControlPlane;
using Mule.ControlPlane.Server;
using Mule.ControlPlane.Storage.EntityFrameworkCore;
using Mule.Scheduling;
using Mule.Scheduling.ControlPlane;

public sealed partial class MuleSchedulingControlPlaneWebTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 27, 21, 0, 0, TimeSpan.Zero);
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    [Fact]
    public async Task SchedulingPagesRenderInsideTheExistingControlPlaneShell()
    {
        await using var application = await CreateApplicationAsync();
        var client = application.GetTestClient();

        foreach (var path in new[] { "/operations/scheduling", "/operations/scheduling/schedules", "/operations/scheduling/executions" })
        {
            var response = await client.GetAsync(path);
            var html = await response.Content.ReadAsStringAsync();

            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Contains("Mule Operations", html);
            Assert.Contains("Scheduling", html);
            Assert.Contains("/_content/Mule.DurableActions.Scheduling.ControlPlane.Web/", html);
            Assert.Contains("zoorce", html, StringComparison.OrdinalIgnoreCase);
        }
    }

    [Fact]
    public async Task DashboardAndGridsExposeProjectedSchedulingData()
    {
        await using var application = await CreateApplicationAsync();
        await IngestSchedulingStateAsync(application);
        var client = application.GetTestClient();

        var dashboard = await client.GetFromJsonAsync<JsonElement>("/operations/scheduling?handler=Snapshot&days=7");
        var schedules = await client.GetFromJsonAsync<JsonElement>("/operations/scheduling/schedules?handler=List&search=invoice");
        var executions = await client.GetFromJsonAsync<JsonElement>("/operations/scheduling/executions?handler=List&days=7&search=trace-42");

        Assert.Equal(1, dashboard.GetProperty("activeSchedules").GetInt32());
        Assert.Equal(1, dashboard.GetProperty("failedOccurrences").GetInt32());
        Assert.Single(dashboard.GetProperty("activity").EnumerateArray());
        var schedule = Assert.Single(schedules.EnumerateArray());
        Assert.Equal("orders", schedule.GetProperty("serviceId").GetString());
        Assert.Equal("invoice.hourly", schedule.GetProperty("name").GetString());
        var execution = Assert.Single(executions.EnumerateArray());
        Assert.Equal("trace-42", execution.GetProperty("correlationId").GetString());
        Assert.Equal("Failed", execution.GetProperty("status").GetString());
    }

    [Fact]
    public async Task ScheduleCommandEndpointCreatesTypedExtensionCommand()
    {
        await using var application = await CreateApplicationAsync();
        var client = application.GetTestClient();

        var response = await SendCommandAsync(client, new
        {
            name = "invoice.hourly",
            serviceId = "orders",
            environment = "test",
            operation = "pause",
            reason = "maintenance"
        });

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var body = await response.Content.ReadFromJsonAsync<JsonElement>();
        Assert.True(Ulid.TryParse(body.GetProperty("commandId").GetString(), out _));
        await using var scope = application.Services.CreateAsyncScope();
        var commands = await scope.ServiceProvider.GetRequiredService<IControlPlaneQueryService>().GetCommandsAsync();
        var command = Assert.Single(commands);
        Assert.Equal(ControlPlaneCommandKind.Extension, command.Kind);
    }

    [Fact]
    public async Task StaticAssetsUseLiveInvalidationCopyControlsAndStableViewportGrids()
    {
        var root = Path.GetFullPath(Path.Combine(
            AppContext.BaseDirectory,
            "..", "..", "..", "..", "..", "src", "Mule.Scheduling.ControlPlane.Web", "wwwroot"));
        var grid = await File.ReadAllTextAsync(Path.Combine(root, "js", "scheduling-grid.js"));
        var dashboard = await File.ReadAllTextAsync(Path.Combine(root, "js", "scheduling-dashboard.js"));
        var css = Whitespace().Replace(await File.ReadAllTextAsync(Path.Combine(root, "css", "scheduling.css")), string.Empty);

        Assert.Contains("agGrid.themeQuartz.withParams", grid);
        Assert.Contains("navigator.clipboard.writeText", grid);
        Assert.Contains("mule:control-plane:changed", grid);
        Assert.Contains("mule:control-plane:changed", dashboard);
        Assert.Contains("new MutationObserver", dashboard);
        Assert.DoesNotContain("setInterval", grid);
        Assert.DoesNotContain("setInterval", dashboard);
        Assert.Contains("height:calc(100dvh-var(--z-topbar-height,52px))", css);
        Assert.Contains("grid-template-rows:autominmax(0,1fr)auto", css);
        Assert.Contains(":root[data-zoorce-theme=\"dark\"]#muleSchedulingGrid", css);
    }

    private static async Task<WebApplication> CreateApplicationAsync()
    {
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions { EnvironmentName = "Testing" });
        var databaseName = Guid.NewGuid().ToString();
        builder.WebHost.UseTestServer();
        builder.Services.AddSingleton<TimeProvider>(new FixedTimeProvider());
        builder.Services.AddMuleControlPlane(controlPlane => controlPlane
            .UseEntityFrameworkCore(options => options.UseInMemoryDatabase(databaseName))
            .UseMuleScheduling()
            .UseWeb(options =>
            {
                options.RoutePrefix = "operations";
                options.ApplicationName = "Mule Operations";
                options.RequireAuthorization = false;
            })
            .UseMuleSchedulingWeb());
        var application = builder.Build();
        application.UseStaticFiles();
        application.MapMuleControlPlaneWeb();
        await application.StartAsync();
        await using var scope = application.Services.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<ControlPlaneDbContext>().Database.EnsureCreatedAsync();
        return application;
    }

    private static async Task IngestSchedulingStateAsync(WebApplication application)
    {
        var identity = Identity();
        var scheduleId = Ulid.NewUlid();
        var schedule = new MuleSchedulingSchedulePayload(
            scheduleId.ToString(), "invoice.hourly", "billing.invoice.v1", "0 * * * *", MuleCronFormat.Standard,
            "UTC", "billing", MuleMisfirePolicy.RunOnce, MuleOverlapPolicy.Queue, MuleScheduleStatus.Active,
            1, 1, Now.AddHours(1), Now.AddDays(-1), Now);
        var execution = new MuleSchedulingOccurrencePayload(
            Ulid.NewUlid().ToString(), scheduleId.ToString(), "invoice.hourly:202611272100", "billing.invoice.v1",
            MuleTaskOccurrenceSource.Schedule, MuleTaskOccurrenceStatus.Failed, Now, Now, "billing", "trace-42",
            Ulid.NewUlid().ToString(), 1, "The downstream API rejected the invoice.", Now, Now, Now);
        await using var scope = application.Services.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>().IngestAsync(identity,
        [
            Envelope(identity, 1, MuleSchedulingControlPlaneContracts.ScheduleChanged, schedule),
            Envelope(identity, 2, MuleSchedulingControlPlaneContracts.OccurrenceChanged, execution)
        ]);
    }

    private static ControlPlaneEventEnvelope Envelope(
        ControlPlaneAgentIdentity identity,
        long sequence,
        ContractType payloadType,
        object payload) => new()
    {
        EventId = Ulid.NewUlid(),
        Agent = identity,
        Sequence = sequence,
        Kind = ControlPlaneEventKind.Extension,
        PayloadType = payloadType,
        Payload = JsonSerializer.SerializeToUtf8Bytes(payload, Json),
        OccurredOnUtc = Now
    };

    private static async Task<HttpResponseMessage> SendCommandAsync(HttpClient client, object body)
    {
        var page = await client.GetAsync("/operations/scheduling/schedules");
        var html = await page.Content.ReadAsStringAsync();
        var token = AntiforgeryToken().Match(html).Groups[1].Value;
        var cookie = page.Headers.GetValues("Set-Cookie").Select(value => value.Split(';')[0])
            .First(value => value.Contains("Antiforgery", StringComparison.OrdinalIgnoreCase));
        using var request = new HttpRequestMessage(HttpMethod.Post, "/operations/scheduling/schedules?handler=Command")
        {
            Content = JsonContent.Create(body)
        };
        request.Headers.Add("Cookie", cookie);
        request.Headers.Add("RequestVerificationToken", WebUtility.HtmlDecode(token));
        return await client.SendAsync(request);
    }

    private static ControlPlaneAgentIdentity Identity() => new()
    {
        ServiceId = ServiceId.From("orders"),
        Environment = EnvironmentId.From("test"),
        InstanceId = InstanceId.From("orders-1"),
        ApplicationVersion = "3.1.0",
        Capabilities = [MuleSchedulingControlPlaneContracts.Capability]
    };

    private sealed class FixedTimeProvider : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => Now;
    }

    [GeneratedRegex("name=\"__RequestVerificationToken\"[^>]*value=\"([^\"]+)\"")]
    private static partial Regex AntiforgeryToken();

    [GeneratedRegex("\\s+")]
    private static partial Regex Whitespace();
}
