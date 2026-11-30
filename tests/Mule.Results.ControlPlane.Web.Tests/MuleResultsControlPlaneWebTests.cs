namespace Mule.Results.ControlPlane.Web.Tests;

using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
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
using Mule.Results;
using Mule.Results.ControlPlane;

public sealed class MuleResultsControlPlaneWebTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 27, 20, 0, 0, TimeSpan.Zero);
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    [Fact]
    public async Task Page_Lists_Filters_And_Inspects_Projected_Results()
    {
        await using var application = await CreateApplicationAsync();
        var actionId = await IngestAsync(application);
        var client = application.GetTestClient();

        var page = await client.GetAsync("/operations/results");
        Assert.Equal(HttpStatusCode.OK, page.StatusCode);
        var html = await page.Content.ReadAsStringAsync();
        Assert.Contains("data-mule-results", html);
        Assert.Contains("data-hours=\"3\"", html);
        Assert.Contains("Action progress and outputs", html);
        Assert.Contains("Progress &amp; outputs", html);

        var rows = await client.GetFromJsonAsync<JsonElement>(
            "/operations/results?handler=List&hours=3&search=orders&tenant=north&resource=invoice-42");
        var row = Assert.Single(rows.EnumerateArray());
        Assert.Equal(actionId.ToString(), row.GetProperty("actionId").GetString());
        Assert.Equal("orders", row.GetProperty("serviceId").GetString());
        Assert.Equal("orders-1", row.GetProperty("instanceId").GetString());
        Assert.Equal("north", row.GetProperty("tenant").GetString());
        Assert.Equal("Completed", row.GetProperty("status").GetString());
        Assert.True(row.GetProperty("hasResult").GetBoolean());

        var details = await client.GetFromJsonAsync<JsonElement>(
            $"/operations/results?handler=Details&actionId={actionId}");
        Assert.Equal("invoice.result", details.GetProperty("result").GetProperty("payloadType").GetString());
        Assert.Equal("Completed", details.GetProperty("action").GetProperty("status").GetString());
        Assert.Single(details.GetProperty("progress").EnumerateArray());
        Assert.Empty((await client.GetFromJsonAsync<JsonElement>(
            "/operations/results?handler=List&hours=3&tenant=south")).EnumerateArray());
    }

    [Fact]
    public async Task Endpoints_Validate_Ranges_Keys_Ids_And_Missing_Actions()
    {
        await using var application = await CreateApplicationAsync();
        await IngestAsync(application);
        var client = application.GetTestClient();

        Assert.Equal(2, (await client.GetFromJsonAsync<JsonElement>(
            "/operations/results?handler=List&days=0&hours=99999")).GetArrayLength());
        Assert.Equal(2, (await client.GetFromJsonAsync<JsonElement>(
            "/operations/results?handler=List&days=99999")).GetArrayLength());
        Assert.Equal(HttpStatusCode.BadRequest, (await client.GetAsync(
            "/operations/results?handler=List&tenant=%21")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await client.GetAsync(
            "/operations/results?handler=List&resource=%21")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await client.GetAsync(
            "/operations/results?handler=Details&actionId=invalid")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync(
            $"/operations/results?handler=Details&actionId={Ulid.NewUlid()}")).StatusCode);
    }

    [Fact]
    public async Task Registration_Navigation_Authorization_And_Default_Route_Are_Optional()
    {
        await using var application = await CreateApplicationAsync(requireAuthorization: true, routePrefix: " ");
        var client = application.GetTestClient();
        var page = await client.GetAsync("/mule-control-plane/results");
        Assert.Equal(HttpStatusCode.OK, page.StatusCode);
        await using var scope = application.Services.CreateAsyncScope();
        var navigation = Assert.Single(scope.ServiceProvider.GetServices<IControlPlaneNavigationContributor>()
            .Where(x => x.GetType().Name.Contains("Results", StringComparison.Ordinal)));
        var item = Assert.Single(navigation.GetItems("/mule-control-plane"));
        Assert.Equal("/mule-control-plane/results", item.Url);
        Assert.Equal("/mule-control-plane/live",
            ActivatorUtilities.CreateInstance<Areas.MuleResultsControlPlane.Pages.IndexModel>(scope.ServiceProvider).LiveHubPath);

        Assert.Throws<ArgumentNullException>(() => MuleResultsControlPlaneWebRegistrationExtensions.UseMuleResultsWeb(null));
    }

    [Fact]
    public async Task PageModel_And_TimeRange_Validate_Dependencies_And_Cancellation()
    {
        await using var application = await CreateApplicationAsync();
        await using var scope = application.Services.CreateAsyncScope();
        var queries = scope.ServiceProvider.GetRequiredService<IMuleResultsControlPlaneQueryService>();
        var options = scope.ServiceProvider.GetRequiredService<IOptions<MuleControlPlaneWebOptions>>();
        var time = scope.ServiceProvider.GetRequiredService<TimeProvider>();
        Assert.Throws<ArgumentNullException>(() => new Areas.MuleResultsControlPlane.Pages.IndexModel(null, options, time));
        Assert.Throws<ArgumentNullException>(() => new Areas.MuleResultsControlPlane.Pages.IndexModel(queries, null, time));
        Assert.Throws<ArgumentNullException>(() => new Areas.MuleResultsControlPlane.Pages.IndexModel(queries, options, null));
        Assert.Throws<ArgumentNullException>(() => ResultsTimeRange.GetSinceUtc(1, null, null));
        Assert.Equal(Now.AddHours(-1), ResultsTimeRange.GetSinceUtc(30, 1, time));
        Assert.Equal(Now.AddDays(-1), ResultsTimeRange.GetSinceUtc(0, null, time));

        var model = new Areas.MuleResultsControlPlane.Pages.IndexModel(queries, options, time);
        Assert.Equal("/operations/live", model.LiveHubPath);
        model.OnGet();
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await model.OnGetListAsync(cancellationToken: cancelled.Token));
    }

    [Fact]
    public async Task Assets_Use_AgGrid_Live_Invalidation_Copy_And_Stable_Viewport()
    {
        var root = Path.GetFullPath(Path.Combine(
            AppContext.BaseDirectory, "..", "..", "..", "..", "..", "src", "Mule.Results.ControlPlane.Web", "wwwroot"));
        var script = await File.ReadAllTextAsync(Path.Combine(root, "js", "results.js"));
        var css = string.Concat((await File.ReadAllTextAsync(Path.Combine(root, "css", "results.css")))
            .Where(character => !char.IsWhiteSpace(character)));

        Assert.Contains("agGrid.themeQuartz.withParams", script);
        Assert.Contains("navigator.clipboard", script);
        Assert.Contains("mule:control-plane:changed", script);
        Assert.Contains("new MutationObserver", script);
        Assert.Contains("let range = { unit: 'hours', value: 3 }", script);
        Assert.Contains("statusCell", script);
        Assert.Contains("Awaiting output", script);
        Assert.Contains("Not produced", script);
        Assert.Contains("The action failed before publishing an output.", script);
        Assert.Contains("grid.setColumnsVisible(['tenant', 'updatedOnUtc'], false)", script);
        Assert.DoesNotContain("setInterval", script);
        Assert.Contains("height:calc(100dvh-var(--z-topbar-height,56px)-36px)", css);
        Assert.Contains("grid-template-rows:autominmax(0,1fr)auto", css);
        Assert.Contains("body:has(.mule-results){overflow:hidden", css);
    }

    private static async Task<WebApplication> CreateApplicationAsync(
        bool requireAuthorization = false,
        string routePrefix = "operations")
    {
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions { EnvironmentName = "Testing" });
        builder.WebHost.UseTestServer();
        builder.Services.AddSingleton<TimeProvider>(new FixedTimeProvider());
        builder.Services.AddAuthorization(options =>
            options.AddPolicy("MuleControlPlane.View", policy => policy.RequireAssertion(_ => true)));
        builder.Services.AddMuleControlPlane(controlPlane => controlPlane
            .UseEntityFrameworkCore(options => options.UseInMemoryDatabase(Guid.NewGuid().ToString()))
            .UseMuleResults()
            .UseWeb(options =>
            {
                options.RoutePrefix = routePrefix;
                options.RequireAuthorization = requireAuthorization;
            })
            .UseMuleResultsWeb());
        var application = builder.Build();
        application.UseStaticFiles();
        application.MapMuleControlPlaneWeb();
        await application.StartAsync();
        await using var scope = application.Services.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<ControlPlaneDbContext>().Database.EnsureCreatedAsync();
        return application;
    }

    private static async Task<Ulid> IngestAsync(WebApplication application)
    {
        var actionId = Ulid.NewUlid();
        await using var scope = application.Services.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>().IngestAsync(Identity(),
        [
            Envelope(actionId, 1, MuleResultsControlPlaneContracts.ActionProgress,
                new MuleActionProgressEvent(Ulid.NewUlid(), 1, 50, "Working", "invoice.progress", 1, "{\"step\":1}")),
            Envelope(actionId, 2, MuleResultsControlPlaneContracts.ActionResult,
                new MuleActionResultEvent("invoice.result", 1, "{\"paid\":true}")),
            Envelope(actionId, 3, Lifecycle(ControlPlaneEventKind.ActionCompleted), new { },
                kind: ControlPlaneEventKind.ActionCompleted),
            Envelope(Ulid.NewUlid(), 4, MuleResultsControlPlaneContracts.ActionProgress,
                new MuleActionProgressEvent(Ulid.NewUlid(), 1, null, null, "background.progress", 1, null),
                new Dictionary<string, string>())
        ]);
        return actionId;
    }

    private static ControlPlaneEventEnvelope Envelope(
        Ulid actionId,
        long sequence,
        ContractType type,
        object payload,
        IReadOnlyDictionary<string, string> metadata = null,
        ControlPlaneEventKind kind = ControlPlaneEventKind.Extension) => new()
    {
        EventId = Ulid.NewUlid(), Agent = Identity(), Sequence = sequence, Kind = kind,
        PayloadType = type, Payload = JsonSerializer.SerializeToUtf8Bytes(payload, payload.GetType(), Json),
        OccurredOnUtc = Now, ActionId = actionId, ActionKey = ActionKey.From("billing.capture.v1"), Lane = "billing",
        CorrelationId = "trace-42", Metadata = metadata ?? new Dictionary<string, string>
        {
            [MuleMetadata.Tenant] = "north", [MuleMetadata.Resource] = "invoice-42"
        }
    };

    private static ContractType Lifecycle(ControlPlaneEventKind kind)
        => ContractType.From($"mule.{kind.ToString().ToLowerInvariant()}.v1");

    private static ControlPlaneAgentIdentity Identity() => new()
    {
        ServiceId = ServiceId.From("orders"), Environment = EnvironmentId.From("test"),
        InstanceId = InstanceId.From("orders-1"), ApplicationVersion = "4.0.0"
    };

    private sealed class FixedTimeProvider : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => Now;
    }
}
