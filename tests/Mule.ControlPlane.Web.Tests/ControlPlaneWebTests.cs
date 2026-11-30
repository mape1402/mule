namespace Mule.ControlPlane.Web.Tests;

using System.Net;
using System.Net.Http.Json;
using System.Reflection;
using System.Security.Claims;
using System.Text.Json;
using System.Text.RegularExpressions;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.AspNetCore.SignalR;
using Microsoft.AspNetCore.TestHost;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Logging.Abstractions;
using Mule.ControlPlane.Server;
using Mule.ControlPlane.Storage.EntityFrameworkCore;
using Mule.ControlPlane.Web;
using NSubstitute;
using Xunit;
using Zoorce.Web.UI.Layout;
using Zoorce.Web.UI.Theming;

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
            Assert.DoesNotContain($"<h1>{(path == "/operations" ? "Dashboard" : path.Split('/').Last().ToUpperInvariant()[0] + path.Split('/').Last()[1..])}</h1>", html, StringComparison.OrdinalIgnoreCase);
            if (path == "/operations/actions")
            {
                Assert.Contains("data-command-dialog", html);
                Assert.Contains("data-copy-error", html);
                Assert.Contains("bootstrap-icons", html);
            }
            if (path is "/operations/actions" or "/operations/agents" or "/operations/commands")
                Assert.DoesNotContain("ag-theme-quartz.css", html, StringComparison.Ordinal);
            if (path is "/operations/agents" or "/operations/commands")
                Assert.Contains("mule-catalog-surface", html, StringComparison.Ordinal);
            if (path == "/operations")
            {
                Assert.Contains("mule-dashboard-charts", html, StringComparison.Ordinal);
                Assert.Contains("data-dashboard-metric-skeleton", html, StringComparison.Ordinal);
                Assert.Contains("data-dashboard-chart-skeleton", html, StringComparison.Ordinal);
                Assert.Contains("aria-busy=\"true\"", html, StringComparison.Ordinal);
            }
            Assert.Contains("data-time-range", html, StringComparison.Ordinal);
            Assert.Contains("data-days=\"120\"", html, StringComparison.Ordinal);
            Assert.Contains("data-hours=\"3\" aria-pressed=\"true\"", html, StringComparison.Ordinal);
            Assert.DoesNotContain("data-days=\"7\" aria-pressed=\"true\"", html, StringComparison.Ordinal);
        }

    }

    [Fact]
    public void WebRegistrationUsesTheAmethystThemeByDefault()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        var builder = Substitute.For<IControlPlaneRegistrationBuilder>();
        builder.Services.Returns(services);

        builder.UseWeb();

        var shell = services.BuildServiceProvider().GetRequiredService<IOptions<ZoorceShellOptions>>().Value;
        Assert.Equal(ZoorceThemePreset.Amethyst, shell.Themes.ActivePreset);
    }

    [Fact]
    public void Time_Ranges_Normalize_Legacy_Days_And_Hour_Overrides()
    {
        var now = DateTimeOffset.Parse("2026-11-27T12:00:00Z");
        var time = new FixedTimeProvider(now);

        Assert.Equal(7, ControlPlaneTimeRange.Normalize(0));
        Assert.Equal(30, ControlPlaneTimeRange.Normalize(30));
        Assert.Null(ControlPlaneTimeRange.NormalizeHours(2));
        Assert.Equal(3, ControlPlaneTimeRange.NormalizeHours(3));
        Assert.Equal(now.AddDays(-1), ControlPlaneTimeRange.GetSinceUtc(1, time));
        Assert.Equal(now.AddHours(-6), ControlPlaneTimeRange.GetSinceUtc(120, 6, time));
        Assert.Throws<ArgumentNullException>(() => ControlPlaneTimeRange.GetSinceUtc(1, null));
    }

    [Fact]
    public async Task StaticAssetsAdaptThirdPartyComponentsToTheZoorceTheme()
    {
        var webRoot = Path.GetFullPath(Path.Combine(
            AppContext.BaseDirectory,
            "..", "..", "..", "..", "..", "src", "Mule.ControlPlane.Web", "wwwroot"));
        var css = await File.ReadAllTextAsync(Path.Combine(webRoot, "css", "control-plane.css"));
        var compactCss = Whitespace().Replace(css, string.Empty);
        var actionsCss = await File.ReadAllTextAsync(Path.Combine(webRoot, "css", "control-plane-actions.css"));
        var compactActionsCss = Whitespace().Replace(actionsCss, string.Empty);
        var catalogCss = await File.ReadAllTextAsync(Path.Combine(webRoot, "css", "control-plane-catalog.css"));
        var compactCatalogCss = Whitespace().Replace(catalogCss, string.Empty);
        var dashboardCss = await File.ReadAllTextAsync(Path.Combine(webRoot, "css", "control-plane-dashboard.css"));
        var compactDashboardCss = Whitespace().Replace(dashboardCss, string.Empty);
        var dashboard = await File.ReadAllTextAsync(Path.Combine(webRoot, "js", "control-plane-dashboard.js"));
        var actions = await File.ReadAllTextAsync(Path.Combine(webRoot, "js", "control-plane-actions.js"));
        var catalog = await File.ReadAllTextAsync(Path.Combine(webRoot, "js", "control-plane-catalog.js"));
        var live = await File.ReadAllTextAsync(Path.Combine(webRoot, "js", "control-plane-live.js"));
        var icon = Path.Combine(webRoot, "images", "mule-icon.png");

        Assert.Contains("--ag-data-background-color:var(--z-surface", compactCss);
        Assert.True(File.Exists(icon));
        Assert.True(new FileInfo(icon).Length > 0);
        Assert.Contains(".z-brand-mark{", compactCss);
        Assert.Contains("images/mule-icon.png", compactCss);
        Assert.Contains("--ag-header-foreground-color:var(--z-text", compactCss);
        Assert.Contains(":root[data-zoorce-theme=\"dark\"].mcp-grid", compactCss);
        Assert.Contains("visualTheme()", dashboard);
        Assert.Contains("new MutationObserver(renderTheme)", dashboard);
        Assert.Contains("new ResizeObserver", dashboard);
        Assert.Contains("url.searchParams.set(range.unit, String(range.value))", dashboard);
        Assert.Contains("[data-hours], [data-days]", dashboard);
        Assert.Contains("showSymbol: activity.length === 1", dashboard);
        Assert.Contains("function activityLabel", dashboard);
        Assert.Contains("root.classList.remove('is-loading')", dashboard);
        Assert.Contains("timeZone: 'UTC'", dashboard);
        Assert.Contains("agGrid.themeQuartz.withParams", actions);
        Assert.Contains("field: 'traceId'", actions);
        Assert.Contains("headerName: 'Service / Agent'", actions);
        Assert.Contains("serviceAgentCell", actions);
        Assert.Contains("navigator.clipboard.writeText", actions);
        Assert.Contains("watchCommand", actions);
        Assert.Contains("Replay #", actions);
        Assert.Contains("Durable status", actions);
        Assert.Contains("command pending. Waiting for an online agent.", actions);
        Assert.Contains("Attempt ${event.attempt", actions);
        Assert.Contains("grid.sizeColumnsToFit()", actions);
        Assert.Contains("dialog.showModal()", actions);
        Assert.Contains("query.set(range.unit, String(range.value))", actions);
        Assert.Contains("row.status !== 'Failed'", actions);
        Assert.Contains("row.status !== 'Pending'", actions);
        Assert.DoesNotContain("window.prompt", actions);
        Assert.DoesNotContain("setInterval", actions);
        Assert.DoesNotContain("setInterval", catalog);
        Assert.DoesNotContain("setInterval", dashboard);
        Assert.Contains(".z-main:has(>.mule-actions-reference)", compactActionsCss);
        Assert.Contains("grid-template-rows:autominmax(0,1fr)auto", compactActionsCss);
        Assert.Contains(".mule-actions-workspace.inspector-open", compactActionsCss);
        Assert.Contains("agGrid.themeQuartz.withParams", catalog);
        Assert.Contains("grid.sizeColumnsToFit()", catalog);
        Assert.Contains("field: 'traceId'", catalog);
        Assert.Contains("relatedActionId", catalog);
        Assert.Contains("navigator.clipboard.writeText", catalog);
        Assert.Contains("url.searchParams.set(range.unit, String(range.value))", catalog);
        Assert.Contains("let range = { unit: 'hours', value: 3 }", catalog);
        Assert.Contains(".z-main:has(>.mule-catalog-reference)", compactCatalogCss);
        Assert.Contains("grid-template-rows:autominmax(0,1fr)auto", compactCatalogCss);
        Assert.Contains(".z-main:has(>.mule-dashboard-reference)", compactDashboardCss);
        Assert.Contains("grid-template-areas:\"activityactivitystatus\"\"backlogfailuresfailures\"", compactDashboardCss);
        Assert.Contains(".mule-dashboard-reference.is-loading.mule-dashboard-chart-skeleton", compactDashboardCss);
        Assert.Contains("constpending=newMap()", Whitespace().Replace(live, string.Empty));
        Assert.Contains("pending.values()", live);
        Assert.Contains("minimumFlushInterval = 5000", live);
        Assert.Contains("document.hidden", live);
        Assert.Contains("visibilitychange", live);
        Assert.Contains("grid.refreshInfiniteCache()", actions);
        Assert.Contains("connection.stop()", live);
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
        Assert.Equal("billing-1", item.GetProperty("instanceId").GetString());
        Assert.Equal("test", item.GetProperty("environment").GetString());
        Assert.Equal("billing.capture", item.GetProperty("actionKey").GetString());
        Assert.Equal("Pending", item.GetProperty("status").GetString());
        Assert.Equal("4bf92f3577b34da6a3ce929d0e0e4736", item.GetProperty("traceId").GetString());

        var filtered = await application.GetTestClient().GetFromJsonAsync<JsonElement>(
            "/operations/actions?handler=List&status=Pending");
        var invalidStatus = await application.GetTestClient().GetFromJsonAsync<JsonElement>(
            "/operations/actions?handler=List&status=not-a-status");
        var normalizedRange = await application.GetTestClient().GetFromJsonAsync<JsonElement>(
            "/operations/actions?handler=List&days=999");
        var hourlyRange = await application.GetTestClient().GetFromJsonAsync<JsonElement>(
            "/operations/actions?handler=List&hours=1");
        var hourlyDashboard = await application.GetTestClient().GetFromJsonAsync<JsonElement>(
            "/operations?handler=Snapshot&hours=1");
        Assert.Single(filtered.GetProperty("items").EnumerateArray());
        Assert.Single(invalidStatus.GetProperty("items").EnumerateArray());
        Assert.Single(normalizedRange.GetProperty("items").EnumerateArray());
        Assert.Single(hourlyRange.GetProperty("items").EnumerateArray());
        Assert.Equal(1, hourlyDashboard.GetProperty("activity").EnumerateArray().Sum(point => point.GetProperty("created").GetInt32()));
    }

    [Fact]
    public async Task EventsEndpointReturnsTheProjectedLifecycleContract()
    {
        await using var application = await CreateApplicationAsync();
        var actionId = Ulid.NewUlid();
        await IngestActionAsync(application, actionId);

        var json = await application.GetTestClient().GetFromJsonAsync<JsonElement>(
            $"/operations/actions?handler=Events&actionId={actionId}");
        var item = Assert.Single(json.EnumerateArray());

        Assert.Equal(actionId.ToString(), item.GetProperty("actionId").GetString());
        Assert.Equal("ActionCreated", item.GetProperty("kind").GetString());
        Assert.Equal("billing-1", item.GetProperty("instanceId").GetString());
        Assert.Equal("mule.action-created.v1", item.GetProperty("payloadType").GetString());
        Assert.Equal("4bf92f3577b34da6a3ce929d0e0e4736", item.GetProperty("traceId").GetString());
    }

    [Fact]
    public async Task EventsEndpointReturnsAttemptDetails()
    {
        await using var application = await CreateApplicationAsync();
        var actionId = Ulid.NewUlid();
        var identity = Identity();
        var now = DateTimeOffset.UtcNow;
        var next = now.AddMinutes(1);
        await using (var scope = application.Services.CreateAsyncScope())
        {
            await scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>().IngestAsync(identity,
            [
                Event(actionId, 1, ControlPlaneEventKind.ActionCreated, now),
                Event(actionId, 2, ControlPlaneEventKind.AttemptStarted, now.AddSeconds(1),
                    JsonSerializer.SerializeToUtf8Bytes(new { Attempt = 1 })),
                Event(actionId, 3, ControlPlaneEventKind.AttemptFailed, now.AddSeconds(2),
                    JsonSerializer.SerializeToUtf8Bytes(new { Error = "temporary", NextAttemptOnUtc = next })),
                Event(actionId, 4, ControlPlaneEventKind.RetryScheduled, now.AddSeconds(3),
                    JsonSerializer.SerializeToUtf8Bytes(new { NextAttemptOnUtc = next }))
            ]);
        }

        var json = await application.GetTestClient().GetFromJsonAsync<JsonElement>(
            $"/operations/actions?handler=Events&actionId={actionId}");
        var events = json.EnumerateArray().ToArray();

        Assert.Equal(4, events.Length);
        Assert.Equal(1, events[1].GetProperty("attempt").GetInt32());
        Assert.Equal(1, events[2].GetProperty("attempt").GetInt32());
        Assert.Equal("temporary", events[2].GetProperty("error").GetString());
        Assert.Equal(next.ToUnixTimeMilliseconds(),
            events[2].GetProperty("nextAttemptOnUtc").GetDateTimeOffset().ToUnixTimeMilliseconds());
        Assert.Equal(1, events[3].GetProperty("attempt").GetInt32());
    }

    [Fact]
    public async Task ActionModelHandlesSparseMalformedAndUntrackedEventDetails()
    {
        var actionId = Ulid.NewUlid();
        var queries = Substitute.For<IControlPlaneQueryService>();
        queries.GetActionEventsAsync(actionId, Arg.Any<CancellationToken>()).Returns(
        [
            Event(actionId, 1, ControlPlaneEventKind.AttemptStarted, DateTimeOffset.UtcNow, "{}"u8.ToArray()) with
            {
                Metadata = null
            },
            Event(actionId, 2, ControlPlaneEventKind.AttemptFailed, DateTimeOffset.UtcNow, "[]"u8.ToArray()),
            Event(actionId, 3, ControlPlaneEventKind.RetryScheduled, DateTimeOffset.UtcNow, "{"u8.ToArray()),
            Event(actionId, 4, ControlPlaneEventKind.ActionCompleted, DateTimeOffset.UtcNow)
        ]);
        var commands = Substitute.For<IControlPlaneCommandService>();
        var model = new Areas.MuleControlPlane.Pages.Actions.IndexModel(
            queries,
            commands,
            Options.Create(new MuleControlPlaneWebOptions()),
            Substitute.For<IAuthorizationService>())
        {
            PageContext = new PageContext { HttpContext = new DefaultHttpContext() }
        };

        var eventsResult = Assert.IsType<JsonResult>(await model.OnGetEventsAsync(actionId.ToString()));
        var events = Assert.IsAssignableFrom<System.Collections.IEnumerable>(eventsResult.Value)
            .Cast<object>()
            .ToArray();
        var missingCommand = Assert.IsType<JsonResult>(await model.OnGetCommandAsync(Ulid.NewUlid().ToString()));

        Assert.Equal(4, events.Length);
        Assert.NotNull(missingCommand.Value);

        var commandId = Ulid.NewUlid();
        commands.GetResultAsync(commandId, Arg.Any<CancellationToken>()).Returns(new ControlPlaneCommandResult
        {
            CommandId = commandId,
            Status = ControlPlaneCommandStatus.Completed,
            Agent = Identity(),
            ErrorCode = "none",
            Message = "done"
        });
        Assert.NotNull(Assert.IsType<JsonResult>(await model.OnGetCommandAsync(commandId.ToString())).Value);

        var replayId = Ulid.NewUlid();
        var toJson = typeof(Areas.MuleControlPlane.Pages.Actions.IndexModel).GetMethod(
            "ToJson",
            BindingFlags.Static | BindingFlags.NonPublic);
        Assert.NotNull(toJson.Invoke(null,
        [
            new ControlPlaneActionSummary
            {
                ActionId = actionId,
                ServiceId = ServiceId.From("billing"),
                Environment = EnvironmentId.From("test"),
                InstanceId = InstanceId.From("billing-1"),
                ActionKey = ActionKey.From("billing.capture"),
                ReplayOfActionId = replayId,
                ReplayRootActionId = replayId,
                ReplayActionId = replayId
            }
        ]));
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
        var recentAgents = await client.GetFromJsonAsync<JsonElement>("/operations/agents?handler=List&hours=3");
        var recentCommands = await client.GetFromJsonAsync<JsonElement>("/operations/commands?handler=List&hours=3");

        Assert.Equal(1, dashboard.GetProperty("connectedInstances").GetInt64());
        Assert.Equal("billing-1", agents.GetProperty("items")[0].GetProperty("instanceId").GetString());
        Assert.Equal("CancelAction", commands.GetProperty("items")[0].GetProperty("kind").GetString());
        Assert.Single(recentAgents.GetProperty("items").EnumerateArray());
        Assert.Single(recentCommands.GetProperty("items").EnumerateArray());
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

    [Fact]
    public async Task ReplayEndpointSchedulesAReplayCommand()
    {
        await using var application = await CreateApplicationAsync();
        var actionId = Ulid.NewUlid();
        await IngestActionAsync(application, actionId);

        var response = await SendActionCommandAsync(application.GetTestClient(), "Replay", new
        {
            ActionId = actionId.ToString(),
            ServiceId = "billing",
            Environment = "test",
            Reason = "operator retry"
        });
        var command = await response.Content.ReadFromJsonAsync<JsonElement>();

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal((int)ControlPlaneCommandKind.ReplayAction, command.GetProperty("kind").GetInt32());
        var commandId = command.GetProperty("commandId").GetString();
        var result = await application.GetTestClient().GetFromJsonAsync<JsonElement>(
            $"/operations/actions?handler=Command&commandId={commandId}");
        Assert.Equal("Pending", result.GetProperty("status").GetString());
        await using var scope = application.Services.CreateAsyncScope();
        var pending = await scope.ServiceProvider.GetRequiredService<IControlPlaneQueryService>().GetCommandsAsync();
        var replay = Assert.Single(pending, item => item.Kind == ControlPlaneCommandKind.ReplayAction);
        Assert.Equal(actionId, replay.RelatedActionId);
        Assert.Equal("4bf92f3577b34da6a3ce929d0e0e4736", replay.TraceId);
        Assert.Equal("invoice-42", replay.CorrelationId);

        var commands = await application.GetTestClient().GetFromJsonAsync<JsonElement>("/operations/commands?handler=List");
        var item = commands.GetProperty("items")[0];
        Assert.Equal(actionId.ToString(), item.GetProperty("relatedActionId").GetString());
        Assert.Equal(replay.TraceId, item.GetProperty("traceId").GetString());
        Assert.Equal(replay.CorrelationId, item.GetProperty("correlationId").GetString());
    }

    [Fact]
    public async Task ActionList_Should_Filter_And_Project_Tenant_Dimensions()
    {
        await using var application = await CreateApplicationAsync();
        var actionId = Ulid.NewUlid();
        await IngestActionAsync(application, actionId);
        var client = application.GetTestClient();

        var response = await client.GetAsync(
            "/operations/actions?handler=List&tenant=tenant:north&resource=payments.api");
        var result = await response.Content.ReadFromJsonAsync<JsonElement>();
        var item = result.GetProperty("items")[0];

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal("tenant:north", item.GetProperty("tenant").GetString());
        Assert.Equal("payments.api", item.GetProperty("resource").GetString());
        Assert.Equal(HttpStatusCode.BadRequest, (await client.GetAsync(
            "/operations/actions?handler=List&tenant=invalid%20tenant")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await client.GetAsync(
            "/operations/actions?handler=List&resource=invalid%20resource")).StatusCode);
    }

    [Fact]
    public async Task ReplayedActionsUseOperationalStatusWithoutLosingDurableFailure()
    {
        await using var application = await CreateApplicationAsync();
        var actionId = Ulid.NewUlid();
        var replayId = Ulid.NewUlid();
        await IngestActionAsync(application, actionId);
        await using (var scope = application.Services.CreateAsyncScope())
        {
            await scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>().IngestAsync(Identity(),
            [
                Event(actionId, 2, ControlPlaneEventKind.RetriesExhausted, DateTimeOffset.UtcNow,
                    JsonSerializer.SerializeToUtf8Bytes(new { Error = "declined" })),
                Event(actionId, 3, ControlPlaneEventKind.ReplayAccepted, DateTimeOffset.UtcNow.AddSeconds(1),
                    JsonSerializer.SerializeToUtf8Bytes(new { ReplayActionId = replayId, ReplayRootActionId = actionId, ReplaySequence = 1 }))
            ]);
        }

        var replayed = await application.GetTestClient().GetFromJsonAsync<JsonElement>(
            "/operations/actions?handler=List&status=Replayed");
        var failed = await application.GetTestClient().GetFromJsonAsync<JsonElement>(
            "/operations/actions?handler=List&status=Failed");
        var item = replayed.GetProperty("items")[0];

        Assert.Equal("Replayed", item.GetProperty("status").GetString());
        Assert.Equal("Failed", item.GetProperty("durableStatus").GetString());
        Assert.Equal(replayId.ToString(), item.GetProperty("replayActionId").GetString());
        Assert.Equal(0, failed.GetProperty("totalCount").GetInt64());
    }

    [Fact]
    public async Task ActionEndpointsRejectMalformedIdentifiers()
    {
        await using var application = await CreateApplicationAsync();
        var client = application.GetTestClient();
        var events = await client.GetAsync("/operations/actions?handler=Events&actionId=invalid");
        var cancel = await SendActionCommandAsync(client, "Cancel", new
        {
            ActionId = "invalid",
            ServiceId = "billing",
            Environment = "test",
            Reason = "test"
        });
        var replay = await SendActionCommandAsync(client, "Replay", new
        {
            ActionId = "invalid",
            ServiceId = "billing",
            Environment = "test",
            Reason = "test"
        });

        Assert.Equal(HttpStatusCode.BadRequest, events.StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, cancel.StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, replay.StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest,
            (await client.GetAsync("/operations/actions?handler=Command&commandId=invalid")).StatusCode);
    }

    [Fact]
    public async Task ActionCommandsHonorTheExecuteAuthorizationPolicy()
    {
        var queries = Substitute.For<IControlPlaneQueryService>();
        var commands = Substitute.For<IControlPlaneCommandService>();
        var authorization = Substitute.For<IAuthorizationService>();
        authorization.AuthorizeAsync(Arg.Any<System.Security.Claims.ClaimsPrincipal>(), Arg.Any<object>(), "execute")
            .Returns(AuthorizationResult.Failed());
        var model = new Areas.MuleControlPlane.Pages.Actions.IndexModel(
            queries,
            commands,
            Options.Create(new MuleControlPlaneWebOptions { RequireAuthorization = true, ExecutePolicy = "execute" }),
            authorization)
        {
            PageContext = new PageContext { HttpContext = new DefaultHttpContext() }
        };

        var result = await model.OnPostCancelAsync(new Areas.MuleControlPlane.Pages.Actions.IndexModel.ActionCommandRequest(
            Ulid.NewUlid().ToString(), "billing", "test", "denied"));

        Assert.IsType<ForbidResult>(result);
        var replay = await model.OnPostReplayAsync(new Areas.MuleControlPlane.Pages.Actions.IndexModel.ActionCommandRequest(
            Ulid.NewUlid().ToString(), "billing", "test", "denied"));
        Assert.IsType<ForbidResult>(replay);
        await commands.DidNotReceiveWithAnyArgs().ScheduleAsync(default);
    }

    [Fact]
    public async Task ActionModelUsesAuthenticatedOperatorAndExposesConfiguredPaths()
    {
        var queries = Substitute.For<IControlPlaneQueryService>();
        var commands = Substitute.For<IControlPlaneCommandService>();
        commands.ScheduleAsync(Arg.Any<ControlPlaneCommandEnvelope>(), Arg.Any<CancellationToken>())
            .Returns(call => call.Arg<ControlPlaneCommandEnvelope>());
        var authorization = Substitute.For<IAuthorizationService>();
        var model = new Areas.MuleControlPlane.Pages.Actions.IndexModel(
            queries,
            commands,
            Options.Create(new MuleControlPlaneWebOptions
            {
                RoutePrefix = "/operations/",
                ExecutePolicy = "execute",
                RequireAuthorization = false
            }),
            authorization)
        {
            PageContext = new PageContext
            {
                HttpContext = new DefaultHttpContext
                {
                    User = new ClaimsPrincipal(new ClaimsIdentity([new Claim(ClaimTypes.Name, "mario")], "tests"))
                }
            }
        };

        model.OnGet();
        var response = Assert.IsType<JsonResult>(await model.OnPostReplayAsync(
            new Areas.MuleControlPlane.Pages.Actions.IndexModel.ActionCommandRequest(
                Ulid.NewUlid().ToString(), "billing", "test", "operator retry")));
        var command = Assert.IsType<ControlPlaneCommandEnvelope>(response.Value);

        Assert.Equal("/operations/live", model.LiveHubPath);
        Assert.Equal("execute", model.ExecutePolicy);
        Assert.Equal("mario", command.RequestedBy);

        model.PageContext = new PageContext { HttpContext = new DefaultHttpContext { User = new ClaimsPrincipal() } };
        var anonymous = Assert.IsType<JsonResult>(await model.OnPostReplayAsync(
            new Areas.MuleControlPlane.Pages.Actions.IndexModel.ActionCommandRequest(
                Ulid.NewUlid().ToString(), "billing", "test", null)));
        Assert.Equal("control-plane", Assert.IsType<ControlPlaneCommandEnvelope>(anonymous.Value).RequestedBy);
    }

    [Fact]
    public async Task DashboardFiltersAndTargetedCommandsSerializeOptionalValues()
    {
        await using var application = await CreateApplicationAsync();
        var identity = Identity();
        await using (var scope = application.Services.CreateAsyncScope())
        {
            await scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>().RecordHeartbeatAsync(
                new ControlPlaneHeartbeat { Agent = identity, SentOnUtc = DateTimeOffset.UtcNow });
            await scope.ServiceProvider.GetRequiredService<IControlPlaneCommandService>().ScheduleAsync(
                Command(identity) with { TargetInstanceId = identity.InstanceId });
        }

        var client = application.GetTestClient();
        var dashboard = await client.GetFromJsonAsync<JsonElement>(
            "/operations?handler=Snapshot&serviceId=billing&environment=test");
        var commands = await client.GetFromJsonAsync<JsonElement>("/operations/commands?handler=List");

        Assert.Equal(1, dashboard.GetProperty("connectedInstances").GetInt64());
        Assert.Equal("billing-1", commands.GetProperty("items")[0].GetProperty("targetInstanceId").GetString());
    }

    [Fact]
    public async Task SignalRDispatcherBatchesChangesAndSurvivesClientFailure()
    {
        var queue = new ControlPlaneChangeQueue();
        var clients = Substitute.For<IHubClients>();
        var proxy = Substitute.For<IClientProxy>();
        clients.All.Returns(proxy);
        var hub = new FakeHubContext(clients, Substitute.For<IGroupManager>());
        var calls = 0;
        proxy.SendCoreAsync(Arg.Any<string>(), Arg.Any<object[]>(), Arg.Any<CancellationToken>())
            .Returns(_ => Interlocked.Increment(ref calls) == 1
                ? Task.FromException(new IOException("disconnected"))
                : Task.CompletedTask);
        using var dispatcher = new SignalRControlPlaneChangeDispatcher(
            queue,
            hub,
            NullLogger<SignalRControlPlaneChangeDispatcher>.Instance);
        await dispatcher.StartAsync(CancellationToken.None);
        var service = ServiceId.From("billing");
        var environment = EnvironmentId.From("test");
        await queue.PublishAsync(new ControlPlaneChange("actions", service, environment));
        await Task.Delay(100);
        await queue.PublishAsync(new ControlPlaneChange("actions", service, environment));
        await queue.PublishAsync(new ControlPlaneChange("dashboard", service, environment, Ulid.NewUlid()));

        await WaitUntilAsync(() => Volatile.Read(ref calls) >= 2, TimeSpan.FromSeconds(3));
        await dispatcher.StopAsync(CancellationToken.None);

        Assert.Equal(2, calls);
    }

    [Fact]
    public async Task SignalRDispatcherCompletesWhenItsQueueIsClosed()
    {
        var queue = new ControlPlaneChangeQueue();
        var clients = Substitute.For<IHubClients>();
        clients.All.Returns(Substitute.For<IClientProxy>());
        using var dispatcher = new SignalRControlPlaneChangeDispatcher(
            queue,
            new FakeHubContext(clients, Substitute.For<IGroupManager>()),
            NullLogger<SignalRControlPlaneChangeDispatcher>.Instance);
        var channel = (System.Threading.Channels.Channel<ControlPlaneChange>)typeof(ControlPlaneChangeQueue)
            .GetField("_channel", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(queue)!;
        channel.Writer.TryComplete();

        var execute = typeof(SignalRControlPlaneChangeDispatcher)
            .GetMethod("ExecuteAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
        await (Task)execute.Invoke(dispatcher, [CancellationToken.None])!;
    }

    [Fact]
    public void WebRegistrationSupportsDefaultsAuthorizationAndNavigationNormalization()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        var builder = Substitute.For<IControlPlaneRegistrationBuilder>();
        builder.Services.Returns(services);
        Assert.Same(builder, builder.UseWeb());
        var razor = services.BuildServiceProvider().GetRequiredService<IOptions<RazorPagesOptions>>().Value;
        Assert.NotEmpty(razor.Conventions);

        var blank = new ControlPlaneNavigationProvider(Options.Create(new MuleControlPlaneWebOptions { RoutePrefix = " " }));
        var custom = new ControlPlaneNavigationProvider(Options.Create(new MuleControlPlaneWebOptions { RoutePrefix = "/ops/" }));
        Assert.Equal("/mule-control-plane", blank.GetItems()[0].Url);
        Assert.Equal("/ops", custom.GetItems()[0].Url);

        var blankServices = new ServiceCollection();
        blankServices.AddLogging();
        var blankBuilder = Substitute.For<IControlPlaneRegistrationBuilder>();
        blankBuilder.Services.Returns(blankServices);
        blankBuilder.UseWeb(options => options.RoutePrefix = " ");
        var blankRazor = blankServices.BuildServiceProvider().GetRequiredService<IOptions<RazorPagesOptions>>().Value;
        Assert.NotEmpty(blankRazor.Conventions);
    }

    [Fact]
    public void WebRegistrationValidatesNullBuildersAndEndpoints()
    {
        Assert.Throws<ArgumentNullException>(() => ControlPlaneWebRegistrationExtensions.UseWeb(null));
        Assert.Throws<ArgumentNullException>(() => ControlPlaneWebRegistrationExtensions.MapMuleControlPlaneWeb(null));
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
            Lane = "payments",
            CorrelationId = "invoice-42",
            Metadata = new Dictionary<string, string>
            {
                ["traceparent"] = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                [MuleMetadata.Tenant] = "tenant:north",
                [MuleMetadata.Resource] = "payments.api"
            }
        };
        await using var scope = application.Services.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>().IngestAsync(identity, [value]);
    }

    private static ControlPlaneEventEnvelope Event(
        Ulid actionId,
        long sequence,
        ControlPlaneEventKind kind,
        DateTimeOffset occurredOnUtc,
        byte[] payload = null) => new()
        {
            EventId = Ulid.NewUlid(),
            Agent = Identity(),
            Sequence = sequence,
            Kind = kind,
            PayloadType = ContractType.From($"mule.{kind.ToString().ToLowerInvariant()}.v1"),
            Payload = payload ?? Array.Empty<byte>(),
            OccurredOnUtc = occurredOnUtc,
            ActionId = actionId,
            ActionKey = ActionKey.From("billing.capture"),
            Lane = "payments"
        };

    private static async Task<HttpResponseMessage> SendActionCommandAsync(HttpClient client, string handler, object body)
    {
        var page = await client.GetAsync("/operations/actions");
        var html = await page.Content.ReadAsStringAsync();
        var token = AntiforgeryToken().Match(html).Groups[1].Value;
        var cookie = page.Headers.GetValues("Set-Cookie").Select(value => value.Split(';')[0])
            .First(value => value.Contains("Antiforgery", StringComparison.OrdinalIgnoreCase));
        using var request = new HttpRequestMessage(HttpMethod.Post, $"/operations/actions?handler={handler}")
        {
            Content = JsonContent.Create(body)
        };
        request.Headers.Add("Cookie", cookie);
        request.Headers.Add("RequestVerificationToken", WebUtility.HtmlDecode(token));
        return await client.SendAsync(request);
    }

    private static async Task WaitUntilAsync(Func<bool> predicate, TimeSpan timeout)
    {
        var deadline = DateTimeOffset.UtcNow.Add(timeout);
        while (!predicate())
        {
            if (DateTimeOffset.UtcNow >= deadline) throw new TimeoutException();
            await Task.Delay(10);
        }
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

    private sealed class FakeHubContext(IHubClients clients, IGroupManager groups) : IHubContext<ControlPlaneChangeHub>
    {
        public IHubClients Clients { get; } = clients;
        public IGroupManager Groups { get; } = groups;
    }

    private sealed class FixedTimeProvider(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }

    [GeneratedRegex("name=\"__RequestVerificationToken\"[^>]*value=\"([^\"]+)\"")]
    private static partial Regex AntiforgeryToken();

    [GeneratedRegex("\\s+")]
    private static partial Regex Whitespace();
}
