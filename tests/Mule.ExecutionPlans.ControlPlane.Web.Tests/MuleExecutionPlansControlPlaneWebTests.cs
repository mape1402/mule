namespace Mule.ExecutionPlans.ControlPlane.Web.Tests;

using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Server;
using Mule.ControlPlane.Storage.EntityFrameworkCore;
using Mule.ControlPlane.Web;

public sealed class MuleExecutionPlansControlPlaneWebTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 27, 20, 0, 0, TimeSpan.Zero);
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    [Fact]
    public async Task Page_Should_List_Filter_And_Inspect_Execution_Plans()
    {
        await using var application = await CreateApplicationAsync();
        var planId = await IngestAsync(application);
        var client = application.GetTestClient();

        var page = await client.GetAsync("/operations/plans");
        Assert.Equal(HttpStatusCode.OK, page.StatusCode);
        var html = await page.Content.ReadAsStringAsync();
        Assert.Contains("data-mule-plans", html);
        Assert.Contains("data-hours=\"3\"", html);
        Assert.Contains("Durable execution plans", html);
        Assert.Contains("Dependency steps", html);

        var rows = await client.GetFromJsonAsync<JsonElement>(
            "/operations/plans?handler=List&hours=3&search=fulfillment&status=Running&tenant=north&resource=order-42");
        var row = Assert.Single(rows.EnumerateArray());
        Assert.Equal(planId.ToString(), row.GetProperty("planId").GetString());
        Assert.Equal("orders", row.GetProperty("serviceId").GetString());
        Assert.Equal("orders-1", row.GetProperty("instanceId").GetString());
        Assert.Equal("north", row.GetProperty("tenant").GetString());
        Assert.Equal(2, row.GetProperty("totalSteps").GetInt32());

        var details = await client.GetFromJsonAsync<JsonElement>(
            $"/operations/plans?handler=Details&planId={planId}");
        var steps = details.GetProperty("steps").EnumerateArray().ToArray();
        Assert.Equal(2, steps.Length);
        Assert.Equal("reserve", steps[0].GetProperty("stepKey").GetString());
        Assert.Equal("reserve", Assert.Single(steps[1].GetProperty("dependsOn").EnumerateArray()).GetString());
        Assert.Empty((await client.GetFromJsonAsync<JsonElement>(
            "/operations/plans?handler=List&hours=3&tenant=south")).EnumerateArray());
    }

    [Fact]
    public async Task Endpoints_Should_Validate_Ranges_Status_Keys_Ids_And_Missing_Plans()
    {
        await using var application = await CreateApplicationAsync();
        await IngestAsync(application);
        var client = application.GetTestClient();

        Assert.Equal(2, (await client.GetFromJsonAsync<JsonElement>(
            "/operations/plans?handler=List&days=0&hours=99999")).GetArrayLength());
        Assert.Equal(2, (await client.GetFromJsonAsync<JsonElement>(
            "/operations/plans?handler=List&days=99999")).GetArrayLength());
        Assert.Equal(HttpStatusCode.BadRequest, (await client.GetAsync(
            "/operations/plans?handler=List&status=unknown")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await client.GetAsync(
            "/operations/plans?handler=List&tenant=%21")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await client.GetAsync(
            "/operations/plans?handler=List&resource=%21")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await client.GetAsync(
            "/operations/plans?handler=Details&planId=invalid")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync(
            $"/operations/plans?handler=Details&planId={Ulid.NewUlid()}")).StatusCode);
    }

    [Fact]
    public async Task Registration_Should_Keep_Navigation_Authorization_And_Default_Route_Optional()
    {
        await using var application = await CreateApplicationAsync(requireAuthorization: true, routePrefix: " ");
        var client = application.GetTestClient();
        Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/mule-control-plane/plans")).StatusCode);
        await using var scope = application.Services.CreateAsyncScope();
        var navigation = Assert.Single(scope.ServiceProvider.GetServices<IControlPlaneNavigationContributor>()
            .Where(x => x.GetType().Name.Contains("ExecutionPlans", StringComparison.Ordinal)));
        var item = Assert.Single(navigation.GetItems("/mule-control-plane"));
        Assert.Equal("/mule-control-plane/plans", item.Url);
        Assert.Equal("/mule-control-plane/live",
            ActivatorUtilities.CreateInstance<Areas.MuleExecutionPlansControlPlane.Pages.IndexModel>(scope.ServiceProvider).LiveHubPath);
        Assert.Throws<ArgumentNullException>(() =>
            MuleExecutionPlansControlPlaneWebRegistrationExtensions.UseMuleExecutionPlansWeb(null));
    }

    [Fact]
    public async Task PageModel_And_TimeRange_Should_Validate_Dependencies_And_Cancellation()
    {
        await using var application = await CreateApplicationAsync();
        await using var scope = application.Services.CreateAsyncScope();
        var queries = scope.ServiceProvider.GetRequiredService<IMuleExecutionPlansControlPlaneQueryService>();
        var options = scope.ServiceProvider.GetRequiredService<IOptions<MuleControlPlaneWebOptions>>();
        var time = scope.ServiceProvider.GetRequiredService<TimeProvider>();
        Assert.Throws<ArgumentNullException>(() =>
            new Areas.MuleExecutionPlansControlPlane.Pages.IndexModel(null, options, time));
        Assert.Throws<ArgumentNullException>(() =>
            new Areas.MuleExecutionPlansControlPlane.Pages.IndexModel(queries, null, time));
        Assert.Throws<ArgumentNullException>(() =>
            new Areas.MuleExecutionPlansControlPlane.Pages.IndexModel(queries, options, null));
        Assert.Throws<ArgumentNullException>(() => ExecutionPlansTimeRange.GetSinceUtc(1, null, null));
        Assert.Equal(Now.AddHours(-1), ExecutionPlansTimeRange.GetSinceUtc(30, 1, time));
        Assert.Equal(Now.AddDays(-1), ExecutionPlansTimeRange.GetSinceUtc(0, null, time));

        var model = new Areas.MuleExecutionPlansControlPlane.Pages.IndexModel(queries, options, time);
        Assert.Equal("/operations/live", model.LiveHubPath);
        model.OnGet();
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await model.OnGetListAsync(cancellationToken: cancelled.Token));
    }

    [Fact]
    public async Task Assets_Should_Use_AgGrid_Copy_Live_Debounce_And_Stable_Viewport()
    {
        var root = Path.GetFullPath(Path.Combine(
            AppContext.BaseDirectory, "..", "..", "..", "..", "..", "src",
            "Mule.ExecutionPlans.ControlPlane.Web", "wwwroot"));
        var script = await File.ReadAllTextAsync(Path.Combine(root, "js", "execution-plans.js"));
        var css = string.Concat((await File.ReadAllTextAsync(Path.Combine(root, "css", "execution-plans.css")))
            .Where(character => !char.IsWhiteSpace(character)));

        Assert.Contains("agGrid.themeQuartz.withParams", script);
        Assert.Contains("navigator.clipboard", script);
        Assert.Contains("mule:control-plane:changed", script);
        Assert.Contains("setTimeout(load, 250)", script);
        Assert.Contains("new MutationObserver", script);
        Assert.Contains("let range = { unit: 'hours', value: 3 }", script);
        Assert.DoesNotContain("setInterval", script);
        Assert.Contains("height:calc(100dvh-var(--z-topbar-height,56px)-36px)", css);
        Assert.Contains("grid-template-rows:autominmax(0,1fr)auto", css);
        Assert.Contains("body:has(.mule-plans){overflow:hidden", css);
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
            .UseMuleExecutionPlans()
            .UseWeb(options =>
            {
                options.RoutePrefix = routePrefix;
                options.RequireAuthorization = requireAuthorization;
            })
            .UseMuleExecutionPlansWeb());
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
        var planId = Ulid.NewUlid();
        var reserveId = Ulid.NewUlid();
        var captureId = Ulid.NewUlid();
        await using var scope = application.Services.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>().IngestAsync(Identity(),
        [
            Envelope(1, MuleExecutionPlansControlPlaneContracts.PlanChanged,
                new MuleExecutionPlanChangedEvent(planId, "orders.fulfillment.v1",
                    MuleExecutionPlanStatus.Running, "order-42", "north", "order-42", null, Now)),
            Envelope(2, MuleExecutionPlansControlPlaneContracts.StepChanged,
                new MuleExecutionPlanStepChangedEvent(planId, reserveId, "reserve", "orders.reserve.v1",
                    Ulid.NewUlid(), MuleExecutionPlanStepStatus.Completed, null, Now, [], "orders")),
            Envelope(3, MuleExecutionPlansControlPlaneContracts.StepChanged,
                new MuleExecutionPlanStepChangedEvent(planId, captureId, "capture", "orders.capture.v1",
                    null, MuleExecutionPlanStepStatus.Pending, null, Now, ["reserve"], "orders")),
            Envelope(4, MuleExecutionPlansControlPlaneContracts.PlanChanged,
                new MuleExecutionPlanChangedEvent(Ulid.NewUlid(), "unscoped.v1",
                    MuleExecutionPlanStatus.Running, "background", null, null, null, Now),
                new Dictionary<string, string>())
        ]);
        return planId;
    }

    private static ControlPlaneEventEnvelope Envelope(
        long sequence,
        ContractType type,
        object payload,
        IReadOnlyDictionary<string, string> metadata = null) => new()
    {
        EventId = Ulid.NewUlid(), Agent = Identity(), Sequence = sequence, Kind = ControlPlaneEventKind.Extension,
        PayloadType = type, Payload = JsonSerializer.SerializeToUtf8Bytes(payload, payload.GetType(), Json),
        OccurredOnUtc = Now, ActionKey = ActionKey.From("mule.execution-plan"), CorrelationId = "order-42",
        Metadata = metadata ?? new Dictionary<string, string>
        {
            [MuleMetadata.Tenant] = "north", [MuleMetadata.Resource] = "order-42"
        }
    };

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
