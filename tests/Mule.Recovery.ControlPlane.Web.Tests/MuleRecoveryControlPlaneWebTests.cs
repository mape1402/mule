namespace Mule.Recovery.ControlPlane.Web.Tests;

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

public sealed partial class MuleRecoveryControlPlaneWebTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 27, 22, 30, 0, TimeSpan.Zero);

    [Fact]
    public async Task WorkbenchRendersInShellAndReturnsFailedActions()
    {
        await using var application = await CreateApplicationAsync();
        var actionId = await IngestFailedActionAsync(application);
        var client = application.GetTestClient();

        var page = await client.GetAsync("/operations/recovery");
        var html = await page.Content.ReadAsStringAsync();
        var preview = await client.GetFromJsonAsync<JsonElement>(
            "/operations/recovery?handler=Preview&hours=3&search=declined&lane=payments&actionKey=billing.capture&serviceId=orders&environment=test");

        Assert.Equal(HttpStatusCode.OK, page.StatusCode);
        Assert.Contains("Mule Operations", html);
        Assert.Contains("Recovery Workbench", html);
        Assert.Contains("zoorce", html, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("data-hours=\"3\" aria-pressed=\"true\"", html);
        Assert.Contains("Repeated patterns", html);
        Assert.Contains("data-recurrence-panel", html);
        Assert.Equal(1, preview.GetProperty("totalFailures").GetInt32());
        var candidate = Assert.Single(preview.GetProperty("candidates").EnumerateArray());
        Assert.Equal(actionId.ToString(), candidate.GetProperty("actionId").GetString());
        Assert.Contains("declined", candidate.GetProperty("error").GetString());

        var daily = await client.GetFromJsonAsync<JsonElement>("/operations/recovery?handler=Preview&days=7");
        Assert.Single(daily.GetProperty("candidates").EnumerateArray());
    }

    [Fact]
    public async Task ExecuteEndpointCreatesAndTracksRecoveryBatch()
    {
        await using var application = await CreateApplicationAsync();
        var actionId = await IngestFailedActionAsync(application);
        var client = application.GetTestClient();

        var response = await SendExecuteAsync(client, new
        {
            actionIds = new[] { actionId.ToString() },
            reason = "dependency restored",
            allowParallelReplay = false
        });

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var batch = await response.Content.ReadFromJsonAsync<JsonElement>();
        Assert.Equal(1, batch.GetProperty("queued").GetInt32());
        var batchId = batch.GetProperty("batchId").GetString();
        var tracked = await client.GetFromJsonAsync<JsonElement>(
            $"/operations/recovery?handler=Batch&batchId={batchId}");
        var recent = await client.GetFromJsonAsync<JsonElement>("/operations/recovery?handler=Recent");
        Assert.Equal(batchId, tracked.GetProperty("batchId").GetString());
        Assert.Single(recent.EnumerateArray());

        var invalidAction = await SendExecuteAsync(client, new
        {
            actionIds = new[] { "invalid" }, reason = "test", allowParallelReplay = false
        });
        var empty = await SendExecuteAsync(client, new
        {
            actionIds = Array.Empty<string>(), reason = "test", allowParallelReplay = false
        });
        Assert.Equal(HttpStatusCode.BadRequest, invalidAction.StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, empty.StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await client.GetAsync(
            "/operations/recovery?handler=Batch&batchId=invalid")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync(
            $"/operations/recovery?handler=Batch&batchId={Ulid.NewUlid()}")).StatusCode);
    }

    [Fact]
    public async Task PageModelValidatesDependenciesAuthorizationIdentityAndPrefix()
    {
        await using var application = await CreateApplicationAsync(requireAuthorization: true, routePrefix: " ");
        await using var scope = application.Services.CreateAsyncScope();
        var services = scope.ServiceProvider;
        var workbench = services.GetRequiredService<IMuleRecoveryWorkbench>();
        var options = services.GetRequiredService<IOptions<MuleControlPlaneWebOptions>>();
        var authorization = services.GetRequiredService<Microsoft.AspNetCore.Authorization.IAuthorizationService>();
        var time = services.GetRequiredService<TimeProvider>();

        Assert.Throws<ArgumentNullException>(() => new Mule.Recovery.ControlPlane.Web.Areas.MuleRecoveryControlPlane.Pages.Workbench.IndexModel(null, options, authorization, time));
        Assert.Throws<ArgumentNullException>(() => new Mule.Recovery.ControlPlane.Web.Areas.MuleRecoveryControlPlane.Pages.Workbench.IndexModel(workbench, null, authorization, time));
        Assert.Throws<ArgumentNullException>(() => new Mule.Recovery.ControlPlane.Web.Areas.MuleRecoveryControlPlane.Pages.Workbench.IndexModel(workbench, options, null, time));
        Assert.Throws<ArgumentNullException>(() => new Mule.Recovery.ControlPlane.Web.Areas.MuleRecoveryControlPlane.Pages.Workbench.IndexModel(workbench, options, authorization, null));
        var model = new Mule.Recovery.ControlPlane.Web.Areas.MuleRecoveryControlPlane.Pages.Workbench.IndexModel(
            workbench, options, authorization, time)
        {
            PageContext = new Microsoft.AspNetCore.Mvc.RazorPages.PageContext
            {
                HttpContext = new Microsoft.AspNetCore.Http.DefaultHttpContext { RequestServices = services }
            }
        };
        Assert.Equal("/mule-control-plane/live", model.LiveHubPath);
        Assert.IsType<Microsoft.AspNetCore.Mvc.ForbidResult>(await model.OnPostExecuteAsync(new(
            [Ulid.NewUlid().ToString()], "blocked", false, null)));
        model.OnGet();
        _ = services.GetRequiredService<IOptions<Microsoft.AspNetCore.Mvc.RazorPages.RazorPagesOptions>>().Value;

        await using var openApplication = await CreateApplicationAsync();
        await using var openScope = openApplication.Services.CreateAsyncScope();
        var openServices = openScope.ServiceProvider;
        var openModel = new Mule.Recovery.ControlPlane.Web.Areas.MuleRecoveryControlPlane.Pages.Workbench.IndexModel(
            openServices.GetRequiredService<IMuleRecoveryWorkbench>(),
            openServices.GetRequiredService<IOptions<MuleControlPlaneWebOptions>>(),
            openServices.GetRequiredService<Microsoft.AspNetCore.Authorization.IAuthorizationService>(),
            openServices.GetRequiredService<TimeProvider>())
        {
            PageContext = new Microsoft.AspNetCore.Mvc.RazorPages.PageContext
            {
                HttpContext = new Microsoft.AspNetCore.Http.DefaultHttpContext { RequestServices = openServices }
            }
        };
        var actionId = await IngestFailedActionAsync(openApplication);
        openModel.HttpContext.User = new ClaimsPrincipal();
        Assert.IsType<Microsoft.AspNetCore.Mvc.JsonResult>(await openModel.OnPostExecuteAsync(new(
            [Ulid.NewUlid().ToString()], "anonymous", false, null)));
        openModel.HttpContext.User = new ClaimsPrincipal(new ClaimsIdentity([], "tests"));
        Assert.IsType<Microsoft.AspNetCore.Mvc.JsonResult>(await openModel.OnPostExecuteAsync(new(
            [Ulid.NewUlid().ToString()], "unnamed", false, null)));
        openModel.HttpContext.User = new ClaimsPrincipal(new ClaimsIdentity(
            [new Claim(ClaimTypes.Name, "recovery-operator")], "tests"));
        Assert.IsType<Microsoft.AspNetCore.Mvc.JsonResult>(await openModel.OnPostExecuteAsync(new(
            [actionId.ToString()], "named", false, null)));
        Assert.IsType<Microsoft.AspNetCore.Mvc.BadRequestObjectResult>(await openModel.OnPostExecuteAsync(null));
        Assert.IsType<Microsoft.AspNetCore.Mvc.BadRequestObjectResult>(await openModel.OnPostExecuteAsync(new(
            null, "missing", false, null)));
    }

    [Fact]
    public async Task AssetsUseAgGridEChartsCopyControlsLiveInvalidationAndStableViewport()
    {
        var root = Path.GetFullPath(Path.Combine(
            AppContext.BaseDirectory,
            "..", "..", "..", "..", "..", "src", "Mule.Recovery.ControlPlane.Web", "wwwroot"));
        var script = await File.ReadAllTextAsync(Path.Combine(root, "js", "recovery.js"));
        var css = Whitespace().Replace(
            await File.ReadAllTextAsync(Path.Combine(root, "css", "recovery.css")), string.Empty);

        Assert.Contains("agGrid.themeQuartz.withParams", script);
        Assert.Contains("echarts.init", script);
        Assert.Contains("navigator.clipboard.writeText", script);
        Assert.Contains("mule:control-plane:changed", script);
        Assert.Contains("new MutationObserver", script);
        Assert.Contains("renderChart(lastGroups)", script);
        Assert.Contains("item.count > 1", script);
        Assert.DoesNotContain("type: 'pie'", script);
        Assert.Contains("let range = { unit: 'hours', value: 3 }", script);
        Assert.DoesNotContain("setInterval", script);
        Assert.Contains("height:calc(100dvh-var(--z-topbar-height,56px)-32px)", css);
        Assert.Contains("grid-template-rows:32px66pxminmax(300px,1fr)", css);
        Assert.Contains(".mule-recovery.has-recurrence{grid-template-rows:32px66pxminmax(130px,.34fr)minmax(300px,1fr)", css);
        Assert.Contains("body:has(.mule-recovery){height:100dvh;overflow:hidden", css);
        Assert.Contains(".mule-recovery-dialog{", css);
    }

    [Fact]
    public void WebRegistrationIsOptionalChainableAndGuarded()
    {
        var services = new ServiceCollection();
        var builder = new RegistrationBuilder(services);
        Assert.Same(builder, builder.UseMuleRecoveryWorkbenchWeb());
        Assert.Contains(services, item => item.ServiceType == typeof(IControlPlaneNavigationContributor));
        Assert.Throws<ArgumentNullException>(() => MuleRecoveryControlPlaneWebRegistrationExtensions.UseMuleRecoveryWorkbenchWeb(null));
    }

    private static async Task<WebApplication> CreateApplicationAsync(
        bool requireAuthorization = false,
        string routePrefix = "operations")
    {
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions { EnvironmentName = "Testing" });
        var databaseName = Guid.NewGuid().ToString();
        builder.WebHost.UseTestServer();
        builder.Services.AddSingleton<TimeProvider>(new FixedTimeProvider());
        builder.Services.AddAuthorization(options =>
        {
            options.AddPolicy("MuleControlPlane.View", policy => policy.RequireAssertion(_ => true));
            options.AddPolicy("MuleControlPlane.Execute", policy => policy.RequireAssertion(_ => false));
        });
        builder.Services.AddMuleControlPlane(controlPlane => controlPlane
            .UseEntityFrameworkCore(options => options.UseInMemoryDatabase(databaseName))
            .UseMuleRecoveryWorkbench()
            .UseWeb(options =>
            {
                options.RoutePrefix = routePrefix;
                options.ApplicationName = "Mule Operations";
                options.RequireAuthorization = requireAuthorization;
            })
            .UseMuleRecoveryWorkbenchWeb());
        var application = builder.Build();
        application.UseStaticFiles();
        application.MapMuleControlPlaneWeb();
        await application.StartAsync();
        await using var scope = application.Services.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<ControlPlaneDbContext>().Database.EnsureCreatedAsync();
        return application;
    }

    private static async Task<Ulid> IngestFailedActionAsync(WebApplication application)
    {
        var actionId = Ulid.NewUlid();
        var identity = Identity();
        var created = Event(actionId, 1, ControlPlaneEventKind.ActionCreated, Array.Empty<byte>());
        var failed = Event(actionId, 2, ControlPlaneEventKind.RetriesExhausted,
            JsonSerializer.SerializeToUtf8Bytes(new { Error = "System.InvalidOperationException: declined" }));
        await using var scope = application.Services.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>().IngestAsync(identity, [created, failed]);
        return actionId;
    }

    private static ControlPlaneEventEnvelope Event(
        Ulid actionId,
        long sequence,
        ControlPlaneEventKind kind,
        byte[] payload) => new()
    {
        EventId = Ulid.NewUlid(),
        Agent = Identity(),
        Sequence = sequence,
        Kind = kind,
        PayloadType = ContractType.From($"mule.{kind.ToString().ToLowerInvariant()}.v1"),
        Payload = payload,
        OccurredOnUtc = Now,
        ActionId = actionId,
        ActionKey = ActionKey.From("billing.capture"),
        Lane = "payments",
        CorrelationId = "invoice-42",
        Metadata = new Dictionary<string, string>
        {
            ["traceparent"] = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
        }
    };

    private static async Task<HttpResponseMessage> SendExecuteAsync(HttpClient client, object body)
    {
        var page = await client.GetAsync("/operations/recovery");
        var html = await page.Content.ReadAsStringAsync();
        var token = AntiforgeryToken().Match(html).Groups[1].Value;
        var cookie = page.Headers.GetValues("Set-Cookie").Select(value => value.Split(';')[0])
            .First(value => value.Contains("Antiforgery", StringComparison.OrdinalIgnoreCase));
        using var request = new HttpRequestMessage(HttpMethod.Post, "/operations/recovery?handler=Execute")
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
        ApplicationVersion = "4.0.0"
    };

    private sealed class FixedTimeProvider : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => Now;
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
