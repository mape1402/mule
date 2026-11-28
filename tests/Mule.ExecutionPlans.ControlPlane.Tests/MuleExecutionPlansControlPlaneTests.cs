namespace Mule.ExecutionPlans.ControlPlane.Tests;

using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Agent;
using Mule.ControlPlane.Server;

public sealed class MuleExecutionPlansControlPlaneTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 27, 20, 0, 0, TimeSpan.Zero);
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    [Fact]
    public async Task Projection_Should_Build_Complete_Plan_And_Ignore_Stale_Updates()
    {
        var projection = new MuleExecutionPlansControlPlaneProjection();
        var identity = Identity();
        var planId = Ulid.NewUlid();
        var reserveId = Ulid.NewUlid();
        var captureId = Ulid.NewUlid();
        var reserveAction = Ulid.NewUlid();
        await projection.ProjectAsync(Envelope(identity, 1, Plan(planId, MuleExecutionPlanStatus.Running, null, Now),
            MuleExecutionPlansControlPlaneContracts.PlanChanged, Now, Metadata()));
        await projection.ProjectAsync(Envelope(identity, 2,
            Step(planId, reserveId, "reserve", MuleExecutionPlanStepStatus.Enqueued, reserveAction, [], null, Now),
            MuleExecutionPlansControlPlaneContracts.StepChanged, Now));
        await projection.ProjectAsync(Envelope(identity, 3,
            Step(planId, captureId, "capture", MuleExecutionPlanStepStatus.Pending, null, ["reserve"], null, Now),
            MuleExecutionPlansControlPlaneContracts.StepChanged, Now));
        Assert.Equal(1, Assert.Single(await projection.GetPlansAsync(Now.AddHours(-1))).ActiveSteps);
        await projection.ProjectAsync(Envelope(identity, 5,
            Step(planId, reserveId, "reserve", MuleExecutionPlanStepStatus.Completed, reserveAction, [], null, Now.AddMinutes(1)),
            MuleExecutionPlansControlPlaneContracts.StepChanged, Now));
        await projection.ProjectAsync(Envelope(identity with { InstanceId = InstanceId.From("stale") }, 4,
            Step(planId, reserveId, "reserve", MuleExecutionPlanStepStatus.Failed, reserveAction, [], "stale", Now),
            MuleExecutionPlansControlPlaneContracts.StepChanged, Now));
        await projection.ProjectAsync(Envelope(identity, 6,
            Plan(planId, MuleExecutionPlanStatus.Completed, null, Now.AddMinutes(2)),
            MuleExecutionPlansControlPlaneContracts.PlanChanged, Now.AddMinutes(1)));
        await projection.ProjectAsync(Envelope(identity, 6,
            Step(planId, reserveId, "reserve", MuleExecutionPlanStepStatus.Completed, reserveAction, [], null, Now),
            MuleExecutionPlansControlPlaneContracts.StepChanged, Now));
        await projection.ProjectAsync(Envelope(identity, 7,
            new MuleExecutionPlanChangedEvent(
                planId, "orders.fulfillment.v1", MuleExecutionPlanStatus.Completed,
                null, null, null, null, Now),
            MuleExecutionPlansControlPlaneContracts.PlanChanged, Now));
        await projection.ProjectAsync(Envelope(identity, 0,
            Plan(planId, MuleExecutionPlanStatus.Failed, "stale", Now.AddMinutes(-1)),
            MuleExecutionPlansControlPlaneContracts.PlanChanged, Now.AddMinutes(-1)));

        var summary = Assert.Single(await projection.GetPlansAsync(Now.AddHours(-1)));
        Assert.Equal(identity.ServiceId, summary.ServiceId);
        Assert.Equal(identity.Environment, summary.Environment);
        Assert.Equal(identity.InstanceId, summary.InstanceId);
        Assert.Equal(planId, summary.PlanId);
        Assert.Equal("orders.fulfillment.v1", summary.PlanKey);
        Assert.Equal(MuleExecutionPlanStatus.Completed, summary.Status);
        Assert.Equal("order-42", summary.CorrelationId);
        Assert.Equal(TenantKey.From("north"), summary.Tenant);
        Assert.Equal(ResourceKey.From("order-42"), summary.Resource);
        Assert.Null(summary.Error);
        Assert.Equal(2, summary.TotalSteps);
        Assert.Equal(1, summary.CompletedSteps);
        Assert.Equal(0, summary.FailedSteps);
        Assert.Equal(0, summary.ActiveSteps);
        Assert.Equal(Now.AddMinutes(2), summary.UpdatedOnUtc);

        var details = await projection.GetPlanAsync(planId);
        Assert.Equal(["reserve", "capture"], details.Steps.Select(x => x.StepKey));
        var capture = details.Steps.Single(x => x.StepKey == "capture");
        Assert.Equal(["reserve"], capture.DependsOn);
        Assert.Equal("orders", capture.Lane);
        Assert.Null(await projection.GetPlanAsync(Ulid.NewUlid()));
    }

    [Fact]
    public async Task Projection_Should_Filter_Search_And_Project_Step_First_Plans()
    {
        var projection = new MuleExecutionPlansControlPlaneProjection();
        var identity = Identity();
        var planId = Ulid.NewUlid();
        var stepId = Ulid.NewUlid();
        var actionId = Ulid.NewUlid();
        await projection.ProjectAsync(Envelope(identity, 2,
            Step(planId, stepId, "charge", MuleExecutionPlanStepStatus.Failed, actionId, [], "declined", Now),
            MuleExecutionPlansControlPlaneContracts.StepChanged, Now,
            new Dictionary<string, string> { [MuleMetadata.Tenant] = "north", [MuleMetadata.Resource] = "order-42" }));
        await projection.ProjectAsync(Envelope(identity, 3,
            new MuleExecutionPlanChangedEvent(
                planId, "orders.fulfillment.v1", MuleExecutionPlanStatus.Failed,
                "order-42", "north", "invoice-42", "plan failed", Now),
            MuleExecutionPlansControlPlaneContracts.PlanChanged, Now));
        await projection.ProjectAsync(Envelope(identity, 4,
            Step(planId, Ulid.NewUlid(), "notify", MuleExecutionPlanStepStatus.Dispatching, null, [], null, Now),
            MuleExecutionPlansControlPlaneContracts.StepChanged, Now));

        foreach (var search in new[]
                 {
                     planId.ToString(), "orders.fulfillment", "orders", "orders-1", "order-42",
                     "north", "invoice-42", "plan failed", "charge", "orders.charge", actionId.ToString(), "declined"
                 })
            Assert.Single(await projection.GetPlansAsync(Now.AddHours(-1), search));
        Assert.Single(await projection.GetPlansAsync(Now.AddHours(-1), status: MuleExecutionPlanStatus.Failed));
        Assert.Single(await projection.GetPlansAsync(Now.AddHours(-1), tenant: TenantKey.From("north")));
        Assert.Single(await projection.GetPlansAsync(Now.AddHours(-1), resource: ResourceKey.From("invoice-42")));
        Assert.Empty(await projection.GetPlansAsync(Now.AddMinutes(1)));
        Assert.Empty(await projection.GetPlansAsync(Now.AddHours(-1), "missing"));
        Assert.Empty(await projection.GetPlansAsync(Now.AddHours(-1), status: MuleExecutionPlanStatus.Completed));
        Assert.Empty(await projection.GetPlansAsync(Now.AddHours(-1), tenant: TenantKey.From("south")));
        Assert.Empty(await projection.GetPlansAsync(Now.AddHours(-1), resource: ResourceKey.From("missing")));

        var blankMetadataPlan = Ulid.NewUlid();
        await projection.ProjectAsync(Envelope(identity, 4,
            new MuleExecutionPlanChangedEvent(
                blankMetadataPlan, "unscoped.v1", MuleExecutionPlanStatus.Running,
                "unscoped", null, null, null, Now),
            MuleExecutionPlansControlPlaneContracts.PlanChanged, Now,
            new Dictionary<string, string> { [MuleMetadata.Tenant] = " ", [MuleMetadata.Resource] = "" }));
        var blank = await projection.GetPlanAsync(blankMetadataPlan);
        Assert.Null(blank.Plan.Tenant);
        Assert.Null(blank.Plan.Resource);
        Assert.Empty(await projection.GetPlansAsync(
            Now.AddHours(-1), tenant: TenantKey.From("missing")));
        Assert.Empty(await projection.GetPlansAsync(
            Now.AddHours(-1), resource: ResourceKey.From("missing")));
        Assert.Empty(await projection.GetPlansAsync(Now.AddHours(-1), "cannot-match-null-values"));
    }

    [Fact]
    public async Task Projection_Should_Validate_Contracts_Payloads_And_Cancellation()
    {
        var projection = new MuleExecutionPlansControlPlaneProjection();
        Assert.True(projection.CanProject(MuleExecutionPlansControlPlaneContracts.PlanChanged));
        Assert.True(projection.CanProject(MuleExecutionPlansControlPlaneContracts.StepChanged));
        Assert.False(projection.CanProject(ContractType.From("unknown.v1")));
        Assert.Throws<ArgumentNullException>(() => projection.ProjectAsync(null));
        await projection.ProjectAsync(Envelope(Identity(), 1, new { }, ContractType.From("unknown.v1"), Now));
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        Assert.Throws<OperationCanceledException>(() => projection.ProjectAsync(
            Envelope(Identity(), 1, new { }, MuleExecutionPlansControlPlaneContracts.PlanChanged, Now), cancelled.Token));
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await projection.ProjectAsync(
            NullPayload(MuleExecutionPlansControlPlaneContracts.PlanChanged)));
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await projection.ProjectAsync(
            NullPayload(MuleExecutionPlansControlPlaneContracts.StepChanged)));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await projection.GetPlansAsync(
            Now, cancellationToken: cancelled.Token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await projection.GetPlanAsync(
            Ulid.NewUlid(), cancelled.Token));
    }

    [Fact]
    public void Registration_Should_Add_Optional_Capability_Module_And_Query()
    {
        var services = new ServiceCollection();
        services.AddOptions<MuleControlPlaneAgentOptions>().Configure(options => options.Identity = Identity() with
        {
            Capabilities = [MuleExecutionPlansControlPlaneContracts.Capability]
        });
        new AgentBuilder(services).UseMuleExecutionPlans();
        services.AddMuleControlPlane(builder => builder.UseMuleExecutionPlans().UseMuleExecutionPlans());
        using var provider = services.BuildServiceProvider();

        var identity = provider.GetRequiredService<IOptions<MuleControlPlaneAgentOptions>>().Value.Identity;
        Assert.Single(identity.Capabilities, MuleExecutionPlansControlPlaneContracts.Capability);
        Assert.IsType<MuleExecutionPlansControlPlaneProjection>(
            provider.GetRequiredService<IMuleExecutionPlansControlPlaneQueryService>());
        var module = Assert.Single(provider.GetServices<IControlPlaneModule>());
        Assert.Equal("Mule Execution Plans", module.Name);
        Assert.Equal(2, module.EventTypes.Count);
        Assert.Empty(module.CommandKinds);

        var identityless = new ServiceCollection();
        identityless.AddOptions<MuleControlPlaneAgentOptions>();
        new AgentBuilder(identityless).UseMuleExecutionPlans();
        using var identitylessProvider = identityless.BuildServiceProvider();
        Assert.Null(identitylessProvider.GetRequiredService<IOptions<MuleControlPlaneAgentOptions>>().Value.Identity);
        Assert.Throws<ArgumentNullException>(() =>
            MuleExecutionPlansControlPlaneRegistrationExtensions.UseMuleExecutionPlans((IControlPlaneAgentBuilder)null));
        Assert.Throws<ArgumentNullException>(() =>
            MuleExecutionPlansControlPlaneRegistrationExtensions.UseMuleExecutionPlans((IControlPlaneRegistrationBuilder)null));
    }

    private static MuleExecutionPlanChangedEvent Plan(
        Ulid id,
        MuleExecutionPlanStatus status,
        string error,
        DateTimeOffset updated)
        => new(id, "orders.fulfillment.v1", status, "order-42", "north", "order-42", error, updated);

    private static MuleExecutionPlanStepChangedEvent Step(
        Ulid planId,
        Ulid stepId,
        string key,
        MuleExecutionPlanStepStatus status,
        Ulid? actionId,
        IReadOnlyCollection<string> dependsOn,
        string error,
        DateTimeOffset updated)
        => new(planId, stepId, key, $"orders.{key}.v1", actionId, status, error, updated, dependsOn, "orders");

    private static IReadOnlyDictionary<string, string> Metadata() => new Dictionary<string, string>
    {
        [MuleMetadata.Tenant] = "north",
        [MuleMetadata.Resource] = "order-42"
    };

    private static ControlPlaneEventEnvelope NullPayload(ContractType type) => Envelope(
        Identity(), 1, new { }, type, Now) with
    {
        Payload = JsonSerializer.SerializeToUtf8Bytes<object>(null, Json)
    };

    private static ControlPlaneEventEnvelope Envelope(
        ControlPlaneAgentIdentity identity,
        long sequence,
        object payload,
        ContractType payloadType,
        DateTimeOffset occurredOnUtc,
        IReadOnlyDictionary<string, string> metadata = null) => new()
    {
        EventId = Ulid.NewUlid(),
        Agent = identity,
        Sequence = sequence,
        Kind = ControlPlaneEventKind.Extension,
        PayloadType = payloadType,
        Payload = JsonSerializer.SerializeToUtf8Bytes(payload, payload.GetType(), Json),
        OccurredOnUtc = occurredOnUtc,
        ActionKey = ActionKey.From("mule.execution-plan"),
        CorrelationId = "order-42",
        Metadata = metadata ?? new Dictionary<string, string>()
    };

    private static ControlPlaneAgentIdentity Identity() => new()
    {
        ServiceId = ServiceId.From("orders"),
        Environment = EnvironmentId.From("test"),
        InstanceId = InstanceId.From("orders-1"),
        ApplicationVersion = "4.0.0"
    };

    private sealed class AgentBuilder(IServiceCollection services) : IControlPlaneAgentBuilder
    {
        public IServiceCollection Services { get; } = services;
    }
}
