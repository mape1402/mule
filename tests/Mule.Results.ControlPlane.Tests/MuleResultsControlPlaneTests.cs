namespace Mule.Results.ControlPlane.Tests;

using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Mule.ControlPlane;
using Mule.ControlPlane.Agent;
using Mule.ControlPlane.Server;

public sealed class MuleResultsControlPlaneTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 27, 20, 0, 0, TimeSpan.Zero);
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    [Fact]
    public async Task Projection_Should_Keep_Newer_Status_And_Map_Lifecycle_Events()
    {
        var projection = new MuleResultsControlPlaneProjection();
        var identity = Identity();
        var actionId = Ulid.NewUlid();
        await projection.ProjectAsync(Envelope(identity, actionId, 10,
            Progress(Ulid.NewUlid(), 1, 10, "Started"), MuleResultsControlPlaneContracts.ActionProgress, Now));
        await projection.ProjectAsync(Envelope(identity, actionId, 9, new { },
            Lifecycle(ControlPlaneEventKind.ActionCompleted), Now, kind: ControlPlaneEventKind.ActionCompleted));
        Assert.Equal(ControlPlaneActionStatus.Locked, (await projection.GetActionAsync(actionId)).Action.Status);

        var cases = new (ControlPlaneEventKind Kind, ControlPlaneActionStatus Status)[]
        {
            (ControlPlaneEventKind.ActionCreated, ControlPlaneActionStatus.Pending),
            (ControlPlaneEventKind.ExecutionStarted, ControlPlaneActionStatus.Locked),
            (ControlPlaneEventKind.AttemptStarted, ControlPlaneActionStatus.Locked),
            (ControlPlaneEventKind.AttemptFailed, ControlPlaneActionStatus.Pending),
            (ControlPlaneEventKind.RetryScheduled, ControlPlaneActionStatus.Pending),
            (ControlPlaneEventKind.ActionCompleted, ControlPlaneActionStatus.Completed),
            (ControlPlaneEventKind.ReplayCompleted, ControlPlaneActionStatus.Completed),
            (ControlPlaneEventKind.RetriesExhausted, ControlPlaneActionStatus.Failed),
            (ControlPlaneEventKind.ReplayFailed, ControlPlaneActionStatus.Failed),
            (ControlPlaneEventKind.ActionCancelled, ControlPlaneActionStatus.Cancelled),
            (ControlPlaneEventKind.ReplayAccepted, ControlPlaneActionStatus.Replayed)
        };
        long sequence = 10;
        foreach (var item in cases)
        {
            await projection.ProjectAsync(Envelope(identity, actionId, ++sequence, new { },
                Lifecycle(item.Kind), Now, kind: item.Kind));
            Assert.Equal(item.Status, (await projection.GetActionAsync(actionId)).Action.Status);
        }

        await projection.ProjectAsync(Envelope(identity, actionId, ++sequence, new { },
            Lifecycle(ControlPlaneEventKind.ActionCreated), Now, kind: ControlPlaneEventKind.ReplayRequested));
        Assert.Equal(ControlPlaneActionStatus.Replayed, (await projection.GetActionAsync(actionId)).Action.Status);
    }

    [Fact]
    public async Task Projection_Tracks_Progress_Result_And_Queryable_Identity()
    {
        var projection = new MuleResultsControlPlaneProjection();
        var actionId = Ulid.NewUlid();
        var firstId = Ulid.NewUlid();
        var secondId = Ulid.NewUlid();
        var identity = Identity();

        await projection.ProjectAsync(Envelope(identity, actionId, 2, Progress(secondId, 2, 70, "Almost done"),
            MuleResultsControlPlaneContracts.ActionProgress, Now,
            new Dictionary<string, string> { [MuleMetadata.Tenant] = "north", [MuleMetadata.Resource] = "invoice-42" }));
        await projection.ProjectAsync(Envelope(identity, actionId, 1, Progress(firstId, 1, 10, "Started"),
            MuleResultsControlPlaneContracts.ActionProgress, Now.AddMinutes(-1)));
        await projection.ProjectAsync(Envelope(identity, actionId, 3, new MuleActionResultEvent("invoice.result", 2, "{\"paid\":true}"),
            MuleResultsControlPlaneContracts.ActionResult, Now.AddMinutes(1)));
        await projection.ProjectAsync(Envelope(identity, actionId, 4, Progress(secondId, 2, 70, "duplicate"),
            MuleResultsControlPlaneContracts.ActionProgress, Now.AddMinutes(2)));

        var summary = Assert.Single(await projection.GetActionsAsync(Now.AddHours(-1), "almost"));
        Assert.Equal(identity.ServiceId, summary.ServiceId);
        Assert.Equal(identity.Environment, summary.Environment);
        Assert.Equal(identity.InstanceId, summary.InstanceId);
        Assert.Equal(ActionKey.From("billing.capture.v1"), summary.ActionKey);
        Assert.Equal("billing", summary.Lane);
        Assert.Equal("trace-42", summary.CorrelationId);
        Assert.Equal(TenantKey.From("north"), summary.Tenant);
        Assert.Equal(ResourceKey.From("invoice-42"), summary.Resource);
        Assert.Equal(2, summary.ProgressEntries);
        Assert.Equal(70, summary.LatestPercent);
        Assert.Equal("Almost done", summary.LatestMessage);
        Assert.Equal("invoice.result", summary.ResultType);
        Assert.Equal(2, summary.ResultVersion);
        Assert.True(summary.HasResult);
        Assert.Equal(ControlPlaneActionStatus.Locked, summary.Status);
        Assert.Equal(Now.AddMinutes(2), summary.UpdatedOnUtc);

        var details = await projection.GetActionAsync(actionId);
        Assert.Equal(["Started", "Almost done"], details.Progress.Select(x => x.Message));
        Assert.Equal("{\"paid\":true}", details.Result.Payload);
        Assert.Null(await projection.GetActionAsync(Ulid.NewUlid()));
    }

    [Fact]
    public async Task Projection_Tracks_Action_Status_Only_For_Actions_With_Progress_Or_Output()
    {
        var projection = new MuleResultsControlPlaneProjection();
        var identity = Identity();
        var ignoredId = Ulid.NewUlid();
        await projection.ProjectAsync(Envelope(identity, ignoredId, 1, new { },
            Lifecycle(ControlPlaneEventKind.ActionCreated), Now, kind: ControlPlaneEventKind.ActionCreated));
        Assert.Empty(await projection.GetActionsAsync(Now.AddHours(-1)));

        var actionId = Ulid.NewUlid();
        await projection.ProjectAsync(Envelope(identity, actionId, 2,
            Progress(Ulid.NewUlid(), 1, 25, "Working"), MuleResultsControlPlaneContracts.ActionProgress, Now));
        Assert.Equal(ControlPlaneActionStatus.Locked, (await projection.GetActionAsync(actionId)).Action.Status);

        await ApplyStatusAsync(ControlPlaneEventKind.AttemptFailed, 3);
        Assert.Equal(ControlPlaneActionStatus.Pending, (await projection.GetActionAsync(actionId)).Action.Status);
        await ApplyStatusAsync(ControlPlaneEventKind.RetryScheduled, 4);
        await ApplyStatusAsync(ControlPlaneEventKind.AttemptStarted, 5);
        Assert.Equal(ControlPlaneActionStatus.Locked, (await projection.GetActionAsync(actionId)).Action.Status);
        await ApplyStatusAsync(ControlPlaneEventKind.RetriesExhausted, 6);
        Assert.Equal(ControlPlaneActionStatus.Failed, (await projection.GetActionAsync(actionId)).Action.Status);

        var completedId = Ulid.NewUlid();
        await projection.ProjectAsync(Envelope(identity, completedId, 7,
            new MuleActionResultEvent("invoice.result", 1, "{}"), MuleResultsControlPlaneContracts.ActionResult, Now));
        await projection.ProjectAsync(Envelope(identity, completedId, 8, new { },
            Lifecycle(ControlPlaneEventKind.ActionCompleted), Now, kind: ControlPlaneEventKind.ActionCompleted));
        Assert.Equal(ControlPlaneActionStatus.Completed, (await projection.GetActionAsync(completedId)).Action.Status);

        var cancelledId = Ulid.NewUlid();
        await projection.ProjectAsync(Envelope(identity, cancelledId, 9,
            Progress(Ulid.NewUlid(), 1, 10, "Started"), MuleResultsControlPlaneContracts.ActionProgress, Now));
        await projection.ProjectAsync(Envelope(identity, cancelledId, 10, new { },
            Lifecycle(ControlPlaneEventKind.ActionCancelled), Now, kind: ControlPlaneEventKind.ActionCancelled));
        Assert.Equal(ControlPlaneActionStatus.Cancelled, (await projection.GetActionAsync(cancelledId)).Action.Status);

        var replayedId = Ulid.NewUlid();
        await projection.ProjectAsync(Envelope(identity, replayedId, 11,
            Progress(Ulid.NewUlid(), 1, 25, "Started"), MuleResultsControlPlaneContracts.ActionProgress, Now));
        await projection.ProjectAsync(Envelope(identity, replayedId, 12, new { },
            Lifecycle(ControlPlaneEventKind.ReplayAccepted), Now, kind: ControlPlaneEventKind.ReplayAccepted));
        Assert.Equal(ControlPlaneActionStatus.Replayed, (await projection.GetActionAsync(replayedId)).Action.Status);

        async Task ApplyStatusAsync(ControlPlaneEventKind kind, long sequence)
            => await projection.ProjectAsync(Envelope(identity, actionId, sequence, new { },
                Lifecycle(kind), Now, kind: kind));
    }

    [Fact]
    public async Task Projection_Applies_All_Filters_And_Ignores_Stale_Or_Unknown_Events()
    {
        var projection = new MuleResultsControlPlaneProjection();
        var actionId = Ulid.NewUlid();
        var identity = Identity();
        await projection.ProjectAsync(Envelope(identity, actionId, 5, Progress(Ulid.NewUlid(), 1, null, "queued"),
            MuleResultsControlPlaneContracts.ActionProgress, Now,
            new Dictionary<string, string> { [MuleMetadata.Tenant] = "north", [MuleMetadata.Resource] = "invoice-42" }));
        await projection.ProjectAsync(Envelope(identity with { InstanceId = InstanceId.From("stale") }, actionId, 4,
            new MuleActionResultEvent("stale", 1, null), MuleResultsControlPlaneContracts.ActionResult,
            Now.AddMinutes(-1), new Dictionary<string, string> { [MuleMetadata.Tenant] = "south" }));
        await projection.ProjectAsync(Envelope(identity, actionId, 3,
            new MuleActionResultEvent("older", 1, null), MuleResultsControlPlaneContracts.ActionResult, Now.AddMinutes(-2)));
        await projection.ProjectAsync(Envelope(identity, Ulid.NewUlid(), 1, new { }, ContractType.From("mule.unknown.v1"), Now));

        Assert.Single(await projection.GetActionsAsync(Now.AddHours(-1), actionId.ToString()));
        Assert.Single(await projection.GetActionsAsync(Now.AddHours(-1), "orders"));
        Assert.Single(await projection.GetActionsAsync(Now.AddHours(-1), "orders-1"));
        Assert.Single(await projection.GetActionsAsync(Now.AddHours(-1), "trace-42"));
        Assert.Single(await projection.GetActionsAsync(Now.AddHours(-1), "north"));
        Assert.Single(await projection.GetActionsAsync(Now.AddHours(-1), "invoice-42"));
        Assert.Single(await projection.GetActionsAsync(Now.AddHours(-1), "billing.capture"));
        Assert.Single(await projection.GetActionsAsync(Now.AddHours(-1), tenant: TenantKey.From("north")));
        Assert.Single(await projection.GetActionsAsync(Now.AddHours(-1), resource: ResourceKey.From("invoice-42")));
        Assert.Empty(await projection.GetActionsAsync(Now.AddMinutes(1)));
        Assert.Empty(await projection.GetActionsAsync(Now.AddHours(-1), "missing"));
        Assert.Empty(await projection.GetActionsAsync(Now.AddHours(-1), tenant: TenantKey.From("south")));
        Assert.Empty(await projection.GetActionsAsync(Now.AddHours(-1), resource: ResourceKey.From("missing")));
        var item = Assert.Single(await projection.GetActionsAsync(Now.AddHours(-1)));
        Assert.Equal(InstanceId.From("orders-1"), item.InstanceId);
        Assert.Equal(TenantKey.From("north"), item.Tenant);
        Assert.Equal("stale", item.ResultType);

        var progressOnlyId = Ulid.NewUlid();
        await projection.ProjectAsync(Envelope(identity, progressOnlyId, 6,
            Progress(Ulid.NewUlid(), 1, null, null), MuleResultsControlPlaneContracts.ActionProgress, Now));
        var resultOnlyId = Ulid.NewUlid();
        await projection.ProjectAsync(Envelope(identity, resultOnlyId, 7,
            new MuleActionResultEvent("result.only", 3, null), MuleResultsControlPlaneContracts.ActionResult, Now));
        var progressOnly = (await projection.GetActionAsync(progressOnlyId)).Action;
        var resultOnly = (await projection.GetActionAsync(resultOnlyId)).Action;
        Assert.False(progressOnly.HasResult);
        Assert.Null(progressOnly.ResultType);
        Assert.Null(progressOnly.ResultVersion);
        Assert.Null(resultOnly.LatestPercent);
        Assert.Null(resultOnly.LatestMessage);
        Assert.Single(await projection.GetActionsAsync(Now.AddHours(-1), tenant: TenantKey.From("north")));
        Assert.Single(await projection.GetActionsAsync(Now.AddHours(-1), resource: ResourceKey.From("invoice-42")));
        Assert.Empty(await projection.GetActionsAsync(Now.AddHours(-1), "cannot-match-null-values"));
    }

    [Fact]
    public async Task Projection_Validates_Inputs_Payloads_And_Cancellation()
    {
        var projection = new MuleResultsControlPlaneProjection();
        Assert.True(projection.CanProject(MuleResultsControlPlaneContracts.ActionProgress));
        Assert.True(projection.CanProject(MuleResultsControlPlaneContracts.ActionResult));
        Assert.True(projection.CanProject(Lifecycle(ControlPlaneEventKind.ActionCompleted)));
        Assert.False(projection.CanProject(ContractType.From("other.v1")));
        Assert.Throws<ArgumentNullException>(() => projection.ProjectAsync(null));
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        Assert.Throws<OperationCanceledException>(() => projection.ProjectAsync(
            Envelope(Identity(), Ulid.NewUlid(), 1, new { }, MuleResultsControlPlaneContracts.ActionProgress, Now),
            cancelled.Token));
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await projection.ProjectAsync(
            NullPayload(MuleResultsControlPlaneContracts.ActionProgress)));
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await projection.ProjectAsync(
            NullPayload(MuleResultsControlPlaneContracts.ActionResult)));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await projection.GetActionsAsync(
            Now, cancellationToken: cancelled.Token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await projection.GetActionAsync(
            Ulid.NewUlid(), cancelled.Token));
    }

    [Fact]
    public void Registration_Adds_Optional_Capability_Module_And_Query_Service()
    {
        var services = new ServiceCollection();
        services.AddOptions<MuleControlPlaneAgentOptions>().Configure(options => options.Identity = Identity() with
        {
            Capabilities = [MuleResultsControlPlaneContracts.Capability]
        });
        new AgentBuilder(services).UseMuleResults();
        services.AddMuleControlPlane(builder => builder.UseMuleResults().UseMuleResults());
        using var provider = services.BuildServiceProvider();

        var identity = provider.GetRequiredService<IOptions<MuleControlPlaneAgentOptions>>().Value.Identity;
        Assert.Single(identity.Capabilities, MuleResultsControlPlaneContracts.Capability);
        Assert.IsType<MuleResultsControlPlaneProjection>(provider.GetRequiredService<IMuleResultsControlPlaneQueryService>());
        var module = Assert.Single(provider.GetServices<IControlPlaneModule>());
        Assert.Equal("Mule Results", module.Name);
        Assert.Equal(2, module.EventTypes.Count);
        Assert.Empty(module.CommandKinds);

        var withoutIdentity = new ServiceCollection();
        withoutIdentity.AddOptions<MuleControlPlaneAgentOptions>();
        new AgentBuilder(withoutIdentity).UseMuleResults();
        using var identityless = withoutIdentity.BuildServiceProvider();
        Assert.Null(identityless.GetRequiredService<IOptions<MuleControlPlaneAgentOptions>>().Value.Identity);
        Assert.Throws<ArgumentNullException>(() => MuleResultsControlPlaneRegistrationExtensions.UseMuleResults((IControlPlaneAgentBuilder)null));
        Assert.Throws<ArgumentNullException>(() => MuleResultsControlPlaneRegistrationExtensions.UseMuleResults((IControlPlaneRegistrationBuilder)null));
    }

    private static ControlPlaneEventEnvelope NullPayload(ContractType type) => Envelope(
        Identity(), Ulid.NewUlid(), 1, new { }, type, Now) with
    {
        Payload = JsonSerializer.SerializeToUtf8Bytes<object>(null, Json)
    };

    private static MuleActionProgressEvent Progress(Ulid id, long sequence, int? percent, string message)
        => new(id, sequence, percent, message, "invoice.progress", 1, $"{{\"message\":\"{message}\"}}");

    private static ContractType Lifecycle(ControlPlaneEventKind kind)
        => ContractType.From($"mule.{kind.ToString().ToLowerInvariant()}.v1");

    private static ControlPlaneEventEnvelope Envelope(
        ControlPlaneAgentIdentity identity,
        Ulid actionId,
        long sequence,
        object payload,
        ContractType payloadType,
        DateTimeOffset occurredOnUtc,
        IReadOnlyDictionary<string, string> metadata = null,
        ControlPlaneEventKind kind = ControlPlaneEventKind.Extension) => new()
    {
        EventId = Ulid.NewUlid(),
        Agent = identity,
        Sequence = sequence,
        Kind = kind,
        PayloadType = payloadType,
        Payload = JsonSerializer.SerializeToUtf8Bytes(payload, payload.GetType(), Json),
        OccurredOnUtc = occurredOnUtc,
        ActionId = actionId,
        ActionKey = ActionKey.From("billing.capture.v1"),
        Lane = "billing",
        CorrelationId = "trace-42",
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
