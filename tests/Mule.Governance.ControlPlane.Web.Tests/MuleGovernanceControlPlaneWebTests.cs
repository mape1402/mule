namespace Mule.Governance.ControlPlane.Web.Tests;

using System.Net;
using System.Net.Http.Json;
using System.Security.Claims;
using System.Text.Json;
using System.Text.RegularExpressions;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Mule.ControlPlane;
using Mule.ControlPlane.Server;
using Mule.ControlPlane.Storage.EntityFrameworkCore;
using Mule.ControlPlane.Web;

public sealed partial class MuleGovernanceControlPlaneWebTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 27, 21, 0, 0, TimeSpan.Zero);
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    [Fact]
    public async Task GovernancePageRendersInsideZoorceShellAndExposesProjectedData()
    {
        await using var application = await CreateApplicationAsync();
        await IngestAsync(application);
        var client = application.GetTestClient();

        var page = await client.GetAsync("/operations/governance");
        var html = await page.Content.ReadAsStringAsync();
        var snapshot = await client.GetFromJsonAsync<JsonElement>(
            "/operations/governance?handler=Snapshot&hours=3&serviceId=orders&environment=test");

        Assert.Equal(HttpStatusCode.OK, page.StatusCode);
        Assert.Contains("Mule Operations", html);
        Assert.Contains("Governance", html);
        Assert.Contains("zoorce", html, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("data-hours=\"3\" aria-pressed=\"true\"", html);
        Assert.Contains("Mule.DurableActions.Governance.ControlPlane.Web", html);
        Assert.Equal(1, snapshot.GetProperty("policies").GetInt32());
        Assert.Equal(4, snapshot.GetProperty("active").GetInt32());
        Assert.Single(snapshot.GetProperty("agents").EnumerateArray());
        Assert.Single(snapshot.GetProperty("recentEvents").EnumerateArray());

        var daily = await client.GetFromJsonAsync<JsonElement>(
            "/operations/governance?handler=Snapshot&days=7");
        Assert.Equal(2, daily.GetProperty("recentEvents").GetArrayLength());
        var missing = await client.GetFromJsonAsync<JsonElement>(
            "/operations/governance?handler=Snapshot&serviceId=missing");
        Assert.Empty(missing.GetProperty("agents").EnumerateArray());
    }

    [Theory]
    [InlineData("pause")]
    [InlineData("resume")]
    [InlineData("reset-circuit")]
    [InlineData("set-limit")]
    public async Task GovernanceCommandEndpointQueuesEverySupportedOperation(string operation)
    {
        await using var application = await CreateApplicationAsync();
        var response = await SendCommandAsync(application.GetTestClient(), new
        {
            operation,
            policyKey = "default",
            limit = operation == "set-limit" ? 8 : (int?)null,
            serviceId = "orders",
            environment = "test",
            instanceId = "orders-1",
            reason = "functional test"
        });

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var result = await response.Content.ReadFromJsonAsync<JsonElement>();
        Assert.True(Ulid.TryParse(result.GetProperty("commandId").GetString(), out _));
    }

    [Fact]
    public async Task CommandEndpointsValidateRequestsAuthorizationAndStatus()
    {
        await using var application = await CreateApplicationAsync();
        var client = application.GetTestClient();
        var missing = await SendCommandAsync(client, new
        {
            operation = "pause", policyKey = "", serviceId = "orders", environment = "test"
        });
        var invalid = await SendCommandAsync(client, new
        {
            operation = "invalid", policyKey = "default", serviceId = "orders", environment = "test"
        });
        var malformedId = await client.GetAsync("/operations/governance?handler=Command&commandId=invalid");
        var pending = await client.GetFromJsonAsync<JsonElement>(
            $"/operations/governance?handler=Command&commandId={Ulid.NewUlid()}");

        Assert.Equal(HttpStatusCode.BadRequest, missing.StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, invalid.StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, malformedId.StatusCode);
        Assert.Equal("Pending", pending.GetProperty("status").GetString());

        await using var secured = await CreateApplicationAsync(requireAuthorization: true);
        await using var scope = secured.Services.CreateAsyncScope();
        var model = ActivatorUtilities.CreateInstance<
            Mule.Governance.ControlPlane.Web.Areas.MuleGovernanceControlPlane.Pages.Dashboard.IndexModel>(
                scope.ServiceProvider);
        model.PageContext = new Microsoft.AspNetCore.Mvc.RazorPages.PageContext
        {
            HttpContext = new Microsoft.AspNetCore.Http.DefaultHttpContext
            {
                RequestServices = scope.ServiceProvider
            }
        };
        Assert.IsType<Microsoft.AspNetCore.Mvc.ForbidResult>(await model.OnPostCommandAsync(new(
            "pause", "default", null, "orders", "test", "orders-1", null)));
    }

    [Fact]
    public async Task PageModelValidatesDependenciesNullCommandsAndFallbackPrefix()
    {
        await using var application = await CreateApplicationAsync(routePrefix: " ");
        await using var scope = application.Services.CreateAsyncScope();
        var services = scope.ServiceProvider;
        var queries = services.GetRequiredService<IMuleGovernanceControlPlaneQueryService>();
        var commands = services.GetRequiredService<IControlPlaneCommandService>();
        var options = services.GetRequiredService<IOptions<MuleControlPlaneWebOptions>>();
        var authorization = services.GetRequiredService<Microsoft.AspNetCore.Authorization.IAuthorizationService>();
        var time = services.GetRequiredService<TimeProvider>();
        Assert.Throws<ArgumentNullException>(() => new Mule.Governance.ControlPlane.Web.Areas.MuleGovernanceControlPlane.Pages.Dashboard.IndexModel(null, commands, options, authorization, time));
        Assert.Throws<ArgumentNullException>(() => new Mule.Governance.ControlPlane.Web.Areas.MuleGovernanceControlPlane.Pages.Dashboard.IndexModel(queries, null, options, authorization, time));
        Assert.Throws<ArgumentNullException>(() => new Mule.Governance.ControlPlane.Web.Areas.MuleGovernanceControlPlane.Pages.Dashboard.IndexModel(queries, commands, null, authorization, time));
        Assert.Throws<ArgumentNullException>(() => new Mule.Governance.ControlPlane.Web.Areas.MuleGovernanceControlPlane.Pages.Dashboard.IndexModel(queries, commands, options, null, time));
        Assert.Throws<ArgumentNullException>(() => new Mule.Governance.ControlPlane.Web.Areas.MuleGovernanceControlPlane.Pages.Dashboard.IndexModel(queries, commands, options, authorization, null));

        var model = ActivatorUtilities.CreateInstance<
            Mule.Governance.ControlPlane.Web.Areas.MuleGovernanceControlPlane.Pages.Dashboard.IndexModel>(services);
        model.PageContext = new Microsoft.AspNetCore.Mvc.RazorPages.PageContext
        {
            HttpContext = new Microsoft.AspNetCore.Http.DefaultHttpContext { RequestServices = services }
        };
        Assert.Equal("/mule-control-plane/live", model.LiveHubPath);
        Assert.IsType<Microsoft.AspNetCore.Mvc.BadRequestObjectResult>(await model.OnPostCommandAsync(null));
        Assert.IsType<Microsoft.AspNetCore.Mvc.BadRequestObjectResult>(await model.OnPostCommandAsync(new(
            "pause", "", null, "orders", "test", null, null)));
        model.HttpContext.User = new ClaimsPrincipal(new ClaimsIdentity(
            [new Claim(ClaimTypes.Name, "governance-operator")], "tests"));
        Assert.IsType<Microsoft.AspNetCore.Mvc.JsonResult>(await model.OnPostCommandAsync(new(
            "pause", "default", null, "orders", "test", null, "maintenance")));
        var queued = await services.GetRequiredService<IControlPlaneQueryService>().GetCommandsAsync();
        Assert.Contains(queued, item => item.RequestedBy == "governance-operator" && item.TargetInstanceId == null);
        model.HttpContext.User = new ClaimsPrincipal();
        Assert.IsType<Microsoft.AspNetCore.Mvc.JsonResult>(await model.OnPostCommandAsync(new(
            "resume", "default", null, "orders", "test", null, "anonymous")));
        queued = await services.GetRequiredService<IControlPlaneQueryService>().GetCommandsAsync();
        Assert.Contains(queued, item => item.RequestedBy == "control-plane");
        var completedModel = new Mule.Governance.ControlPlane.Web.Areas.MuleGovernanceControlPlane.Pages.Dashboard.IndexModel(
            queries, new CompletedCommandService(), options, authorization, time);
        var completedResult = Assert.IsType<Microsoft.AspNetCore.Mvc.JsonResult>(
            await completedModel.OnGetCommandAsync(Ulid.NewUlid().ToString()));
        var completed = JsonSerializer.SerializeToElement(completedResult.Value, Json);
        Assert.Equal("Completed", completed.GetProperty("status").GetString());
        Assert.Equal("done", completed.GetProperty("message").GetString());
        model.OnGet();
        _ = services.GetRequiredService<IOptions<Microsoft.AspNetCore.Mvc.RazorPages.RazorPagesOptions>>().Value;
    }

    [Fact]
    public async Task StaticAssetsProvideResponsiveGridSkeletonsRangesAndStableThemeRefresh()
    {
        var root = Path.GetFullPath(Path.Combine(
            AppContext.BaseDirectory,
            "..", "..", "..", "..", "..", "src", "Mule.Governance.ControlPlane.Web", "wwwroot"));
        var script = await File.ReadAllTextAsync(Path.Combine(root, "js", "governance.js"));
        var css = Whitespace().Replace(
            await File.ReadAllTextAsync(Path.Combine(root, "css", "governance.css")), string.Empty);

        Assert.Contains("agGrid.themeQuartz.withParams", script);
        Assert.Contains("echarts.init", script);
        Assert.Contains("mule:control-plane:changed", script);
        Assert.Contains("new MutationObserver", script);
        Assert.Contains("renderChart(lastEvents)", script);
        Assert.Contains("url.searchParams.set(range.unit", script);
        Assert.Contains("let range = { unit: 'hours', value: 3 }", script);
        Assert.DoesNotContain("setInterval", script);
        Assert.Contains(".mule-skeleton", css);
        Assert.Contains("height:calc(100dvh-var(--z-topbar-height,56px)-32px)", css);
        Assert.Contains("body:has(.mule-governance){height:100dvh;overflow:hidden", css);
        Assert.Contains("@media(max-width:900px)", css);
    }

    [Fact]
    public void WebRegistrationIsOptionalChainableAndValidatesBuilder()
    {
        var services = new ServiceCollection();
        var builder = new RegistrationBuilder(services);
        Assert.Same(builder, builder.UseMuleGovernanceWeb());
        Assert.Contains(services, item => item.ServiceType == typeof(IControlPlaneNavigationContributor));
        Assert.Throws<ArgumentNullException>(() => MuleGovernanceControlPlaneWebRegistrationExtensions.UseMuleGovernanceWeb(null));
    }

    private static async Task<WebApplication> CreateApplicationAsync(
        bool requireAuthorization = false,
        string routePrefix = "operations")
    {
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions { EnvironmentName = "Testing" });
        builder.WebHost.UseTestServer();
        builder.Services.AddSingleton<TimeProvider>(new FixedTimeProvider());
        builder.Services.AddAuthorization(options =>
        {
            options.AddPolicy("MuleControlPlane.View", policy => policy.RequireAssertion(_ => true));
            options.AddPolicy("MuleControlPlane.Execute", policy => policy.RequireAssertion(_ => false));
        });
        builder.Services.AddMuleControlPlane(controlPlane => controlPlane
            .UseEntityFrameworkCore(options => options.UseInMemoryDatabase(Guid.NewGuid().ToString()))
            .UseMuleGovernance()
            .UseWeb(options =>
            {
                options.RoutePrefix = routePrefix;
                options.ApplicationName = "Mule Operations";
                options.RequireAuthorization = requireAuthorization;
            })
            .UseMuleGovernanceWeb());
        var application = builder.Build();
        application.UseStaticFiles();
        application.MapMuleControlPlaneWeb();
        await application.StartAsync();
        await using var scope = application.Services.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<ControlPlaneDbContext>().Database.EnsureCreatedAsync();
        return application;
    }

    private static async Task IngestAsync(WebApplication application)
    {
        var identity = Identity();
        await using var scope = application.Services.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>().IngestAsync(identity,
        [
            Envelope(identity, 1, MuleGovernanceControlPlaneContracts.Snapshot, new MuleGovernanceSnapshotPayload(
                [new("default", 4, 12, 8, 0, null, 100, 5, 1, false)], Now)),
            Envelope(identity, 2, MuleGovernanceControlPlaneContracts.Throttled, Event("rate-limit"), Now.AddHours(-2)),
            Envelope(identity, 3, MuleGovernanceControlPlaneContracts.CircuitOpened, Event("circuit-open"), Now.AddDays(-2))
        ]);
    }

    private static MuleGovernanceEventPayload Event(string reason) => new(
        Ulid.NewUlid().ToString(), "billing.capture.v1", "billing", "tenant-a", "invoice-42",
        "default", reason, Now.AddMinutes(1));

    private static ControlPlaneEventEnvelope Envelope(
        ControlPlaneAgentIdentity identity,
        long sequence,
        ContractType payloadType,
        object payload,
        DateTimeOffset? occurredOnUtc = null) => new()
    {
        EventId = Ulid.NewUlid(),
        Agent = identity,
        Sequence = sequence,
        Kind = ControlPlaneEventKind.Extension,
        PayloadType = payloadType,
        Payload = JsonSerializer.SerializeToUtf8Bytes(payload, Json),
        OccurredOnUtc = occurredOnUtc ?? Now
    };

    private static async Task<HttpResponseMessage> SendCommandAsync(HttpClient client, object body)
    {
        var page = await client.GetAsync("/operations/governance");
        var html = await page.Content.ReadAsStringAsync();
        var token = AntiforgeryToken().Match(html).Groups[1].Value;
        var cookie = page.Headers.GetValues("Set-Cookie").Select(value => value.Split(';')[0])
            .First(value => value.Contains("Antiforgery", StringComparison.OrdinalIgnoreCase));
        using var request = new HttpRequestMessage(HttpMethod.Post, "/operations/governance?handler=Command")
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
        ApplicationVersion = "4.0.0",
        Capabilities = [MuleGovernanceControlPlaneContracts.Capability]
    };

    private sealed class FixedTimeProvider : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => Now;
    }

    private sealed class CompletedCommandService : IControlPlaneCommandService
    {
        public ValueTask<ControlPlaneCommandEnvelope> ScheduleAsync(
            ControlPlaneCommandEnvelope command,
            CancellationToken cancellationToken = default)
            => ValueTask.FromResult(command);

        public ValueTask<ControlPlaneCommandResult> GetResultAsync(
            Ulid commandId,
            CancellationToken cancellationToken = default)
            => ValueTask.FromResult<ControlPlaneCommandResult>(new()
            {
                CommandId = commandId,
                Status = ControlPlaneCommandStatus.Completed,
                Agent = Identity(),
                OccurredOnUtc = Now,
                Message = "done"
            });
    }

    private sealed class RegistrationBuilder(IServiceCollection services) : IControlPlaneRegistrationBuilder
    {
        public IServiceCollection Services { get; } = services;

        public IControlPlaneRegistrationBuilder Configure(Action<MuleControlPlaneServerOptions> configure)
        {
            Services.Configure(configure);
            return this;
        }
    }

    [GeneratedRegex("name=\"__RequestVerificationToken\"[^>]*value=\"([^\"]+)\"")]
    private static partial Regex AntiforgeryToken();

    [GeneratedRegex("\\s+")]
    private static partial Regex Whitespace();
}
