namespace Mule.ControlPlane.Tests;

public sealed class ControlPlaneContractTests
{
    [Fact]
    public void ReadModelsProvideStableRecordValueSemantics()
    {
        var action = new ControlPlaneActionSummary
        {
            ActionId = Ulid.NewUlid(),
            ServiceId = ServiceId.From("contracts"),
            Environment = EnvironmentId.From("tests"),
            InstanceId = InstanceId.From("contracts-1"),
            ActionKey = ActionKey.From("contracts.action"),
            CreatedOnUtc = DateTimeOffset.UtcNow,
            UpdatedOnUtc = DateTimeOffset.UtcNow
        };
        var point = new ControlPlaneActivityPoint(DateTimeOffset.UtcNow, 1, 2, 3, 4);
        var dashboard = new ControlPlaneDashboardSnapshot { Pending = 1, Activity = [point] };

        Assert.Contains("ControlPlaneActionSummary", action.ToString());
        Assert.Contains("ControlPlaneActivityPoint", point.ToString());
        Assert.Contains("ControlPlaneDashboardSnapshot", dashboard.ToString());
        Assert.Equal(2, (dashboard with { Pending = 2 }).Pending);
    }

    [Theory]
    [InlineData(" orders ", "orders")]
    [InlineData("Production", "Production")]
    public void TypedIdentifiersNormalizeValues(string input, string expected)
    {
        Assert.Equal(expected, ServiceId.From(input).Value);
        Assert.Equal(expected, InstanceId.From(input).Value);
        Assert.Equal(expected, EnvironmentId.From(input).Value);
        Assert.Equal(expected, ContractType.From(input).Value);
    }

    [Fact]
    public void TypedIdentifiersRejectMissingAndOversizedValues()
    {
        Assert.Throws<ArgumentException>(() => ServiceId.From(" "));
        Assert.Throws<ArgumentException>(() => InstanceId.From(null));
        Assert.Throws<ArgumentOutOfRangeException>(() => EnvironmentId.From(new string('a', 257)));
        Assert.Throws<ArgumentOutOfRangeException>(() => ContractType.From(new string('a', 257)));
        Assert.Equal(string.Empty, default(ServiceId).ToString());
        Assert.Equal(string.Empty, default(InstanceId).ToString());
        Assert.Equal(string.Empty, default(EnvironmentId).ToString());
        Assert.Equal(string.Empty, default(ContractType).ToString());
    }

    [Fact]
    public void EnvelopesUseVersionedDefaults()
    {
        var identity = Identity();
        var eventEnvelope = new ControlPlaneEventEnvelope
        {
            EventId = Ulid.NewUlid(),
            Agent = identity,
            Kind = ControlPlaneEventKind.ActionCreated,
            PayloadType = ContractType.From("mule.action-created.v1")
        };
        var command = new ControlPlaneCommandEnvelope
        {
            CommandId = Ulid.NewUlid(),
            Kind = ControlPlaneCommandKind.CancelAction,
            ServiceId = identity.ServiceId,
            Environment = identity.Environment,
            PayloadType = ContractType.From("mule.cancel-action.v1")
        };

        Assert.Equal(ControlPlaneEventEnvelope.CurrentContractVersion, eventEnvelope.ContractVersion);
        Assert.Equal(ControlPlaneCommandEnvelope.CurrentContractVersion, command.ContractVersion);
        Assert.Empty(eventEnvelope.Payload);
        Assert.Empty(command.Payload);
        Assert.Empty(eventEnvelope.Metadata);

        IControlPlaneCommandHandler handler = new LegacyCommandHandler();
        Assert.False(handler.CanHandle(null));
        Assert.True(handler.CanHandle(command));
        Assert.False(handler.CanHandle(command with { Kind = ControlPlaneCommandKind.ReplayAction }));
        IControlPlaneCommandHandler typedHandler = new TypedCommandHandler();
        Assert.True(typedHandler.CanHandle(command));
        Assert.False(typedHandler.CanHandle(command with
        {
            PayloadType = ContractType.From("mule.replay-action.v1")
        }));
    }

    [Fact]
    public void ReadModelsExposeStableEmptyCollections()
    {
        var dashboard = new ControlPlaneDashboardSnapshot();
        var page = new ControlPlaneActionPage([], 0, 1, 25);

        Assert.Empty(dashboard.Activity);
        Assert.Empty(dashboard.BacklogByLane);
        Assert.Empty(dashboard.FailuresByActionKey);
        Assert.Empty(page.Items);
    }

    [Fact]
    public void ContractRecordsPreserveEveryPublicValue()
    {
        var now = DateTimeOffset.UtcNow;
        var actionId = Ulid.NewUlid();
        var requestId = Ulid.NewUlid();
        var replay = new ReplayActionCommand(actionId, requestId, "operator", "retry", now, true);
        var activity = new ControlPlaneActivityPoint(now, 1, 2, 3, 4);
        var cursor = new ControlPlaneCursor(42, Ulid.NewUlid());
        var execution = ControlPlaneCommandExecutionResult.Completed("done", [1, 2]);
        var rejected = ControlPlaneCommandExecutionResult.Rejected("denied", "no");
        var result = new ControlPlaneCommandResult
        {
            CommandId = Ulid.NewUlid(),
            Status = ControlPlaneCommandStatus.Completed,
            Agent = Identity()
        };

        Assert.Equal(actionId, replay.ActionId);
        Assert.Equal(requestId, replay.RequestId);
        Assert.True(replay.AllowParallelReplay);
        Assert.Equal(4, activity.Cancelled);
        Assert.Equal(42, cursor.Sequence);
        Assert.Equal([1, 2], execution.Payload);
        Assert.Equal("denied", rejected.ErrorCode);
        Assert.Empty(result.Payload);
    }

    [Fact]
    public async Task TimeRangeOverloadsRemainCompatibleWithLegacyQueryProviders()
    {
        var now = DateTimeOffset.UtcNow;
        IControlPlaneQueryService queries = new LegacyQueryService(now);

        var dashboard = await queries.GetDashboardAsync(null, null, now.AddDays(-7));
        var agents = await queries.GetAgentsAsync(null, null, now.AddDays(-7));
        var commands = await queries.GetCommandsAsync(100, now.AddDays(-7));

        Assert.Equal(2, dashboard.Pending);
        Assert.Single(agents);
        Assert.Single(commands);
    }

    private static ControlPlaneAgentIdentity Identity() => new()
    {
        ServiceId = ServiceId.From("orders"),
        InstanceId = InstanceId.From("orders-1"),
        Environment = EnvironmentId.From("test"),
        ApplicationVersion = "1.0.0"
    };

    private sealed class LegacyQueryService(DateTimeOffset now) : IControlPlaneQueryService
    {
        public ValueTask<ControlPlaneActionPage> GetActionsAsync(
            ControlPlaneActionQuery query,
            CancellationToken cancellationToken = default)
            => ValueTask.FromResult(new ControlPlaneActionPage([], 0, 1, 25));

        public ValueTask<ControlPlaneActionSummary> GetActionAsync(
            Ulid actionId,
            CancellationToken cancellationToken = default)
            => ValueTask.FromResult<ControlPlaneActionSummary>(null);

        public ValueTask<IReadOnlyCollection<ControlPlaneEventEnvelope>> GetActionEventsAsync(
            Ulid actionId,
            CancellationToken cancellationToken = default)
            => ValueTask.FromResult<IReadOnlyCollection<ControlPlaneEventEnvelope>>([]);

        public ValueTask<ControlPlaneDashboardSnapshot> GetDashboardAsync(
            ServiceId? serviceId = null,
            EnvironmentId? environment = null,
            CancellationToken cancellationToken = default)
            => ValueTask.FromResult(new ControlPlaneDashboardSnapshot { Pending = 2 });

        public ValueTask<IReadOnlyCollection<ControlPlaneAgentSummary>> GetAgentsAsync(
            ServiceId? serviceId = null,
            EnvironmentId? environment = null,
            CancellationToken cancellationToken = default)
            => ValueTask.FromResult<IReadOnlyCollection<ControlPlaneAgentSummary>>([
                new(ServiceId.From("orders"), EnvironmentId.From("test"), InstanceId.From("recent"), "1.0.0", now, 0, 0, null),
                new(ServiceId.From("orders"), EnvironmentId.From("test"), InstanceId.From("stale"), "1.0.0", now.AddDays(-10), 0, 0, null)
            ]);

        public ValueTask<IReadOnlyCollection<ControlPlaneCommandSummary>> GetCommandsAsync(
            int take = 100,
            CancellationToken cancellationToken = default)
            => ValueTask.FromResult<IReadOnlyCollection<ControlPlaneCommandSummary>>([
                new(Ulid.NewUlid(), ControlPlaneCommandKind.CancelAction, ServiceId.From("orders"), EnvironmentId.From("test"), null, ControlPlaneCommandStatus.Pending, now, null, "tests", null, null),
                new(Ulid.NewUlid(), ControlPlaneCommandKind.CancelAction, ServiceId.From("orders"), EnvironmentId.From("test"), null, ControlPlaneCommandStatus.Pending, now.AddDays(-10), null, "tests", null, null)
            ]);
    }

    private sealed class LegacyCommandHandler : IControlPlaneCommandHandler
    {
        public ControlPlaneCommandKind Kind => ControlPlaneCommandKind.CancelAction;

        public ValueTask<ControlPlaneCommandExecutionResult> ExecuteAsync(
            ControlPlaneCommandEnvelope command,
            CancellationToken cancellationToken = default)
            => ValueTask.FromResult(ControlPlaneCommandExecutionResult.Completed());
    }

    private sealed class TypedCommandHandler : IControlPlaneCommandHandler
    {
        public ControlPlaneCommandKind Kind => ControlPlaneCommandKind.CancelAction;

        public ContractType CommandType => ContractType.From("mule.cancel-action.v1");

        public ValueTask<ControlPlaneCommandExecutionResult> ExecuteAsync(
            ControlPlaneCommandEnvelope command,
            CancellationToken cancellationToken = default)
            => ValueTask.FromResult(ControlPlaneCommandExecutionResult.Completed());
    }
}
