namespace Mule.Scheduling.ControlPlane.Web.Tests;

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
            if (path is "/operations/scheduling" or "/operations/scheduling/executions")
            {
                Assert.Contains("data-hours=\"3\" aria-pressed=\"true\"", html, StringComparison.Ordinal);
                Assert.DoesNotContain("data-days=\"7\" aria-pressed=\"true\"", html, StringComparison.Ordinal);
            }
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
        var filteredSchedules = await client.GetFromJsonAsync<JsonElement>(
            "/operations/scheduling/schedules?handler=List&serviceId=orders&environment=test");
        var executions = await client.GetFromJsonAsync<JsonElement>("/operations/scheduling/executions?handler=List&days=7&search=trace-42");

        Assert.Equal(1, dashboard.GetProperty("activeSchedules").GetInt32());
        Assert.Equal(1, dashboard.GetProperty("failedOccurrences").GetInt32());
        var dailyActivity = dashboard.GetProperty("activity").EnumerateArray().ToArray();
        Assert.Equal(7, dailyActivity.Length);
        Assert.Equal(new DateTimeOffset(Now.UtcDateTime.Date.AddDays(-6), TimeSpan.Zero),
            dailyActivity[0].GetProperty("onUtc").GetDateTimeOffset());
        Assert.Equal(new DateTimeOffset(Now.UtcDateTime.Date, TimeSpan.Zero),
            dailyActivity[^1].GetProperty("onUtc").GetDateTimeOffset());
        Assert.Equal(1, dailyActivity[^1].GetProperty("scheduled").GetInt32());
        Assert.Equal(1, dailyActivity[^1].GetProperty("failed").GetInt32());
        var schedule = Assert.Single(schedules.EnumerateArray());
        Assert.Equal("orders", schedule.GetProperty("serviceId").GetString());
        Assert.Equal("invoice.hourly", schedule.GetProperty("name").GetString());
        Assert.Single(filteredSchedules.EnumerateArray());
        var execution = Assert.Single(executions.EnumerateArray());
        Assert.Equal("trace-42", execution.GetProperty("correlationId").GetString());
        Assert.Equal("Failed", execution.GetProperty("status").GetString());

        var hourly = await client.GetFromJsonAsync<JsonElement>(
            "/operations/scheduling?handler=Snapshot&days=1&serviceId=orders&environment=test");
        var normalized = await client.GetFromJsonAsync<JsonElement>(
            "/operations/scheduling/executions?handler=List&days=2&serviceId=orders&environment=test");
        var hourlyActivity = hourly.GetProperty("activity").EnumerateArray().ToArray();
        Assert.Equal(24, hourlyActivity.Length);
        Assert.Equal(Now.AddHours(-23), hourlyActivity[0].GetProperty("onUtc").GetDateTimeOffset());
        Assert.Equal(Now, hourlyActivity[^1].GetProperty("onUtc").GetDateTimeOffset());
        Assert.Equal(1, hourlyActivity[^1].GetProperty("scheduled").GetInt32());
        Assert.Single(normalized.EnumerateArray());

        foreach (var days in new[] { 30, 90, 120 })
        {
            var ranged = await client.GetFromJsonAsync<JsonElement>(
                $"/operations/scheduling?handler=Snapshot&days={days}");
            Assert.Equal(days, ranged.GetProperty("activity").GetArrayLength());
        }

        var defaultRange = await client.GetFromJsonAsync<JsonElement>(
            "/operations/scheduling?handler=Snapshot&days=2");
        Assert.Equal(7, defaultRange.GetProperty("activity").GetArrayLength());

        foreach (var range in new[] { (Hours: 1, Minutes: 5), (Hours: 3, Minutes: 15), (Hours: 6, Minutes: 30) })
        {
            var ranged = await client.GetFromJsonAsync<JsonElement>(
                $"/operations/scheduling?handler=Snapshot&hours={range.Hours}");
            var activity = ranged.GetProperty("activity").EnumerateArray().ToArray();
            Assert.Equal(12, activity.Length);
            Assert.Equal(Now.AddMinutes(-range.Minutes * 11), activity[0].GetProperty("onUtc").GetDateTimeOffset());
            Assert.Equal(Now, activity[^1].GetProperty("onUtc").GetDateTimeOffset());
            Assert.Equal(1, activity[^1].GetProperty("scheduled").GetInt32());
        }

        var hourlyExecutions = await client.GetFromJsonAsync<JsonElement>(
            "/operations/scheduling/executions?handler=List&hours=1");
        var invalidHourlyRange = await client.GetFromJsonAsync<JsonElement>(
            "/operations/scheduling?handler=Snapshot&hours=2&days=30");
        Assert.Single(hourlyExecutions.EnumerateArray());
        Assert.Equal(30, invalidHourlyRange.GetProperty("activity").GetArrayLength());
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
        Assert.True(Ulid.TryParse(body.GetProperty("commandId").GetString(), out var commandId));
        await using var scope = application.Services.CreateAsyncScope();
        var commands = await scope.ServiceProvider.GetRequiredService<IControlPlaneQueryService>().GetCommandsAsync();
        var command = Assert.Single(commands);
        Assert.Equal(ControlPlaneCommandKind.Extension, command.Kind);
        var store = scope.ServiceProvider.GetRequiredService<IControlPlaneServerStore>();
        var claimed = Assert.Single(await store.ClaimCommandsAsync(Identity(), 1, Now));
        await store.RecordCommandResultAsync(new()
        {
            CommandId = commandId,
            Status = ControlPlaneCommandStatus.Completed,
            Agent = Identity(),
            OccurredOnUtc = Now,
            Message = "done",
            DispatchToken = claimed.DispatchToken
        });
        var completed = await client.GetFromJsonAsync<JsonElement>(
            $"/operations/scheduling/schedules?handler=Command&commandId={commandId}");
        Assert.Equal("Completed", completed.GetProperty("status").GetString());
    }

    [Theory]
    [InlineData("resume")]
    [InlineData("trigger")]
    [InlineData("delete")]
    public async Task ScheduleCommandEndpointAcceptsEverySupportedOperation(string operation)
    {
        await using var application = await CreateApplicationAsync();
        var response = await SendCommandAsync(application.GetTestClient(), new
        {
            name = "invoice.hourly",
            serviceId = "orders",
            environment = "test",
            operation,
            reason = "coverage"
        });

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
    }

    [Fact]
    public async Task ScheduleEndpointsRejectInvalidRequestsAndReportPendingCommands()
    {
        await using var application = await CreateApplicationAsync();
        var client = application.GetTestClient();

        var missingName = await SendCommandAsync(client, new
        {
            name = "",
            serviceId = "orders",
            environment = "test",
            operation = "pause"
        });
        var invalidOperation = await SendCommandAsync(client, new
        {
            name = "invoice.hourly",
            serviceId = "orders",
            environment = "test",
            operation = "invalid"
        });
        var invalidId = await client.GetAsync("/operations/scheduling/schedules?handler=Command&commandId=invalid");
        var pending = await client.GetFromJsonAsync<JsonElement>(
            $"/operations/scheduling/schedules?handler=Command&commandId={Ulid.NewUlid()}");

        Assert.Equal(HttpStatusCode.BadRequest, missingName.StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, invalidOperation.StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, invalidId.StatusCode);
        Assert.Equal("Pending", pending.GetProperty("status").GetString());
    }

    [Fact]
    public async Task ScheduleCommandsHonorTheConfiguredAuthorizationPolicy()
    {
        await using var application = await CreateApplicationAsync(requireAuthorization: true);
        await using var scope = application.Services.CreateAsyncScope();
        var model = ActivatorUtilities.CreateInstance<
            Mule.Scheduling.ControlPlane.Web.Areas.MuleSchedulingControlPlane.Pages.Schedules.IndexModel>(
                scope.ServiceProvider);
        model.PageContext = new Microsoft.AspNetCore.Mvc.RazorPages.PageContext
        {
            HttpContext = new Microsoft.AspNetCore.Http.DefaultHttpContext
            {
                RequestServices = scope.ServiceProvider
            }
        };
        var response = await model.OnPostCommandAsync(new(
            "invoice.hourly", "orders", "test", "pause", null));

        Assert.IsType<Microsoft.AspNetCore.Mvc.ForbidResult>(response);
    }

    [Fact]
    public async Task PageModelsValidateDependenciesAndNullCommands()
    {
        await using var application = await CreateApplicationAsync();
        await using var scope = application.Services.CreateAsyncScope();
        var services = scope.ServiceProvider;
        var queries = services.GetRequiredService<IMuleSchedulingControlPlaneQueryService>();
        var options = services.GetRequiredService<IOptions<Mule.ControlPlane.Web.MuleControlPlaneWebOptions>>();
        var time = services.GetRequiredService<TimeProvider>();
        var commands = services.GetRequiredService<IControlPlaneCommandService>();
        var authorization = services.GetRequiredService<Microsoft.AspNetCore.Authorization.IAuthorizationService>();

        Assert.Throws<ArgumentNullException>(() => new Mule.Scheduling.ControlPlane.Web.Areas.MuleSchedulingControlPlane.Pages.Dashboard.IndexModel(null, options, time));
        Assert.Throws<ArgumentNullException>(() => new Mule.Scheduling.ControlPlane.Web.Areas.MuleSchedulingControlPlane.Pages.Dashboard.IndexModel(queries, null, time));
        Assert.Throws<ArgumentNullException>(() => new Mule.Scheduling.ControlPlane.Web.Areas.MuleSchedulingControlPlane.Pages.Dashboard.IndexModel(queries, options, null));
        Assert.Throws<ArgumentNullException>(() => new Mule.Scheduling.ControlPlane.Web.Areas.MuleSchedulingControlPlane.Pages.Executions.IndexModel(null, options, time));
        Assert.Throws<ArgumentNullException>(() => new Mule.Scheduling.ControlPlane.Web.Areas.MuleSchedulingControlPlane.Pages.Executions.IndexModel(queries, null, time));
        Assert.Throws<ArgumentNullException>(() => new Mule.Scheduling.ControlPlane.Web.Areas.MuleSchedulingControlPlane.Pages.Executions.IndexModel(queries, options, null));
        Assert.Throws<ArgumentNullException>(() => new Mule.Scheduling.ControlPlane.Web.Areas.MuleSchedulingControlPlane.Pages.Schedules.IndexModel(null, commands, options, authorization, time));
        Assert.Throws<ArgumentNullException>(() => new Mule.Scheduling.ControlPlane.Web.Areas.MuleSchedulingControlPlane.Pages.Schedules.IndexModel(queries, null, options, authorization, time));
        Assert.Throws<ArgumentNullException>(() => new Mule.Scheduling.ControlPlane.Web.Areas.MuleSchedulingControlPlane.Pages.Schedules.IndexModel(queries, commands, null, authorization, time));
        Assert.Throws<ArgumentNullException>(() => new Mule.Scheduling.ControlPlane.Web.Areas.MuleSchedulingControlPlane.Pages.Schedules.IndexModel(queries, commands, options, null, time));
        Assert.Throws<ArgumentNullException>(() => new Mule.Scheduling.ControlPlane.Web.Areas.MuleSchedulingControlPlane.Pages.Schedules.IndexModel(queries, commands, options, authorization, null));

        var model = new Mule.Scheduling.ControlPlane.Web.Areas.MuleSchedulingControlPlane.Pages.Schedules.IndexModel(
            queries, commands, options, authorization, time)
        {
            PageContext = new Microsoft.AspNetCore.Mvc.RazorPages.PageContext
            {
                HttpContext = new Microsoft.AspNetCore.Http.DefaultHttpContext
                {
                    RequestServices = services
                }
            }
        };
        Assert.IsType<Microsoft.AspNetCore.Mvc.BadRequestObjectResult>(await model.OnPostCommandAsync(null));
        Assert.IsType<Microsoft.AspNetCore.Mvc.BadRequestObjectResult>(await model.OnPostCommandAsync(new(
            "invoice.hourly", "orders", "test", null, null)));

        model.HttpContext.User = new ClaimsPrincipal(new ClaimsIdentity(
            [new Claim(ClaimTypes.Name, "scheduling-operator")],
            "tests"));
        Assert.IsType<Microsoft.AspNetCore.Mvc.JsonResult>(await model.OnPostCommandAsync(new(
            "invoice.hourly", "orders", "test", "trigger", "manual verification")));
        model.HttpContext.User = new ClaimsPrincipal();
        Assert.IsType<Microsoft.AspNetCore.Mvc.JsonResult>(await model.OnPostCommandAsync(new(
            "invoice.hourly", "orders", "test", "pause", "identity fallback")));
        var stored = await services.GetRequiredService<IControlPlaneQueryService>().GetCommandsAsync();
        Assert.Contains(stored, command => command.RequestedBy == "scheduling-operator");
    }

    [Fact]
    public async Task Dashboard_Excludes_Activity_Outside_The_Selected_Window()
    {
        var query = new WindowQueryService(
        [
            OccurrenceSummary(Now.AddHours(-2)),
            OccurrenceSummary(Now.AddHours(1))
        ]);
        var model = new Mule.Scheduling.ControlPlane.Web.Areas.MuleSchedulingControlPlane.Pages.Dashboard.IndexModel(
            query,
            Options.Create(new Mule.ControlPlane.Web.MuleControlPlaneWebOptions()),
            new FixedTimeProvider());

        var result = Assert.IsType<Microsoft.AspNetCore.Mvc.JsonResult>(
            await model.OnGetSnapshotAsync(hours: 1));
        var json = JsonSerializer.SerializeToElement(result.Value, Json);

        Assert.Equal(0, json.GetProperty("activity").EnumerateArray()
            .Sum(point => point.GetProperty("scheduled").GetInt32()));
    }

    [Fact]
    public void Scheduling_Time_Range_Preserves_Legacy_Overload()
    {
        var time = new FixedTimeProvider();
        Assert.Equal(Now.AddDays(-1), SchedulingTimeRange.GetSinceUtc(1, time));
        Assert.Equal(Now.AddHours(-3), SchedulingTimeRange.GetSinceUtc(30, 3, time));
        Assert.Throws<ArgumentNullException>(() => SchedulingTimeRange.GetSinceUtc(1, null));
    }

    [Fact]
    public async Task EmptyRoutePrefixUsesTheSchedulingDefault()
    {
        await using var application = await CreateApplicationAsync(routePrefix: " ");
        _ = application.Services.GetRequiredService<IOptions<Microsoft.AspNetCore.Mvc.RazorPages.RazorPagesOptions>>().Value;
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
        Assert.Contains("boundaryGap: false", dashboard);
        Assert.Contains("hideOverlap: true", dashboard);
        Assert.Contains("minute: '2-digit'", dashboard);
        Assert.Contains("areaStyle: index === 0", dashboard);
        Assert.Contains("showSymbol: points.length === 1", dashboard);
        Assert.DoesNotContain("type: 'bar'", dashboard);
        Assert.Contains("[data-hours], [data-days]", grid);
        Assert.Contains("url.searchParams.set(range.unit, range.value)", grid);
        Assert.Contains("[data-hours], [data-days]", dashboard);
        Assert.Contains("url.searchParams.set(range.unit, range.value)", dashboard);
        Assert.Contains("let range = { unit: 'hours', value: 3 }", grid);
        Assert.Contains("let range = { unit: 'hours', value: 3 }", dashboard);
        Assert.DoesNotContain("setInterval", grid);
        Assert.DoesNotContain("setInterval", dashboard);
        Assert.Contains("height:calc(100dvh-var(--z-topbar-height,52px))", css);
        Assert.Contains("grid-template-rows:autominmax(0,1fr)auto", css);
        Assert.Contains(":root[data-zoorce-theme=\"dark\"]#muleSchedulingGrid", css);
        Assert.Contains(".mule-scheduling-dialog{position:fixed;inset:0", css);
        Assert.Contains(".mule-scheduling-details{inset:var(--z-topbar-height,56px)00auto", css);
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
            .UseMuleScheduling()
            .UseWeb(options =>
            {
                options.RoutePrefix = routePrefix;
                options.ApplicationName = "Mule Operations";
                options.RequireAuthorization = requireAuthorization;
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

    private static MuleSchedulingOccurrenceSummary OccurrenceSummary(DateTimeOffset scheduledOnUtc)
        => new(
            ServiceId.From("orders"),
            EnvironmentId.From("test"),
            InstanceId.From("orders-1"),
            new MuleSchedulingOccurrencePayload(
                Ulid.NewUlid().ToString(),
                null,
                $"window:{scheduledOnUtc.UtcTicks}",
                "billing.invoice.v1",
                MuleTaskOccurrenceSource.Enqueue,
                MuleTaskOccurrenceStatus.Pending,
                scheduledOnUtc,
                scheduledOnUtc,
                MuleSettings.DefaultLane,
                null,
                null,
                0,
                null,
                scheduledOnUtc,
                scheduledOnUtc,
                null));

    private sealed class WindowQueryService(
        IReadOnlyCollection<MuleSchedulingOccurrenceSummary> occurrences)
        : IMuleSchedulingControlPlaneQueryService
    {
        public ValueTask<IReadOnlyCollection<MuleSchedulingScheduleSummary>> GetSchedulesAsync(
            ServiceId? serviceId = null,
            EnvironmentId? environment = null,
            string search = null,
            CancellationToken cancellationToken = default)
            => ValueTask.FromResult<IReadOnlyCollection<MuleSchedulingScheduleSummary>>([]);

        public ValueTask<IReadOnlyCollection<MuleSchedulingOccurrenceSummary>> GetOccurrencesAsync(
            DateTimeOffset sinceUtc,
            ServiceId? serviceId = null,
            EnvironmentId? environment = null,
            string search = null,
            CancellationToken cancellationToken = default)
            => ValueTask.FromResult(occurrences);

        public ValueTask<MuleSchedulingDashboardSnapshot> GetDashboardAsync(
            DateTimeOffset sinceUtc,
            ServiceId? serviceId = null,
            EnvironmentId? environment = null,
            CancellationToken cancellationToken = default)
            => ValueTask.FromResult(new MuleSchedulingDashboardSnapshot(0, 0, 0, 0, 0, 0));
    }

    private sealed class FixedTimeProvider : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => Now;
    }

    [GeneratedRegex("name=\"__RequestVerificationToken\"[^>]*value=\"([^\"]+)\"")]
    private static partial Regex AntiforgeryToken();

    [GeneratedRegex("\\s+")]
    private static partial Regex Whitespace();
}
