namespace Mule.Recovery.ControlPlane.Tests;

using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Mule.ControlPlane;
using Mule.ControlPlane.Server;
using NSubstitute;

public sealed class MuleRecoveryWorkbenchTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 27, 22, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task PreviewGroupsFailuresNormalizesErrorsAndMarksReplayEligibility()
    {
        var queries = Substitute.For<IControlPlaneQueryService>();
        var actions = new[]
        {
            Action(error: "System.InvalidOperationException: declined\r\n at handler"),
            Action(error: "System.InvalidOperationException: declined\n at another handler"),
            Action(error: " ", replayActionId: Ulid.NewUlid()),
            Action(error: new string('x', 600)) with { TerminalOnUtc = null, UpdatedOnUtc = Now.AddMinutes(-1) }
        };
        queries.GetActionsAsync(Arg.Any<ControlPlaneActionQuery>(), Arg.Any<CancellationToken>())
            .Returns(new ControlPlaneActionPage(actions, 8, 1, 3));
        var workbench = Create(queries, maximumPreviewSize: 3);
        var query = new MuleRecoveryQuery(
            Now.AddDays(-7), "declined", "billing", "billing.capture.v1",
            ServiceId.From("orders"), EnvironmentId.From("test"), 50);

        var preview = await workbench.PreviewAsync(query);

        Assert.Equal(8, preview.TotalFailures);
        Assert.Equal(4, preview.Returned);
        Assert.Equal(3, preview.Eligible);
        Assert.Equal(3, preview.Groups.Count);
        Assert.Equal(2, preview.Groups.First().Count);
        Assert.Equal("System.InvalidOperationException: declined", preview.Candidates.First().Error);
        Assert.Equal("Unknown failure", preview.Candidates.ElementAt(2).Error);
        Assert.Equal(512, preview.Candidates.Last().Error.Length);
        Assert.Equal(actions[0].ActionId, preview.Candidates.First().ActionId);
        Assert.Equal(actions[0].ServiceId, preview.Candidates.First().ServiceId);
        Assert.Equal(actions[0].Environment, preview.Candidates.First().Environment);
        Assert.Equal(actions[0].InstanceId, preview.Candidates.First().InstanceId);
        Assert.Equal("billing", preview.Candidates.First().Lane);
        Assert.Equal("trace-42", preview.Candidates.First().TraceId);
        Assert.Equal("invoice-42", preview.Candidates.First().CorrelationId);
        Assert.Equal(3, preview.Candidates.First().Attempts);
        Assert.Equal(Now, preview.Candidates.First().FailedOnUtc);
        Assert.False(preview.Candidates.ElementAt(2).Eligible);
        Assert.Contains("replay already exists", preview.Candidates.ElementAt(2).IneligibleReason, StringComparison.OrdinalIgnoreCase);
        Assert.NotEmpty(preview.Candidates.First().FailureFingerprint);
        Assert.Equal(preview.Candidates.First().FailureFingerprint, preview.Groups.First().FailureFingerprint);
        Assert.Equal("System.InvalidOperationException: declined", preview.Groups.First().Error);
        await queries.Received(1).GetActionsAsync(
            Arg.Is<ControlPlaneActionQuery>(value =>
                value.PageSize == 3
                && value.Search == "declined"
                && value.Lane == "billing"
                && value.ActionKey == "billing.capture.v1"
                && value.ServiceId == ServiceId.From("orders")
                && value.Environment == EnvironmentId.From("test")
                && value.OperationalStatus == ControlPlaneActionStatus.Failed
                && value.SinceUtc == Now.AddDays(-7)),
            Arg.Any<CancellationToken>());
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await workbench.PreviewAsync(null));
    }

    [Fact]
    public async Task PreviewGroupsEquivalentFailuresWithVolatileIdentifiers()
    {
        var queries = Substitute.For<IControlPlaneQueryService>();
        var actions = new[]
        {
            Action(error: "System.InvalidOperationException: rejected work-01M8G7YCXR3S63JCF8749ZTGHQ"),
            Action(error: "System.InvalidOperationException: rejected work-01M8G7Y0PEK6T0XGMBMNN4PXQ5"),
            Action(error: "System.InvalidOperationException: rejected request 4bf92f3577b34da6a3ce929d0e0e4736"),
            Action(error: "System.InvalidOperationException: rejected request a45af05ae9e6b5cc946b8b30dda08912")
        };
        queries.GetActionsAsync(Arg.Any<ControlPlaneActionQuery>(), Arg.Any<CancellationToken>())
            .Returns(new ControlPlaneActionPage(actions, actions.Length, 1, actions.Length));

        var preview = await Create(queries).PreviewAsync(new MuleRecoveryQuery(Now.AddHours(-3)));
        var candidates = preview.Candidates.ToArray();

        Assert.Equal(2, preview.Groups.Count);
        Assert.All(preview.Groups, group => Assert.Equal(2, group.Count));
        Assert.All(preview.Groups, group => Assert.Contains("<id>", group.Error));
        Assert.Equal(candidates[0].FailureFingerprint, candidates[1].FailureFingerprint);
        Assert.Equal(candidates[2].FailureFingerprint, candidates[3].FailureFingerprint);
        Assert.NotEqual(candidates[0].FailureFingerprint, candidates[2].FailureFingerprint);
    }

    [Fact]
    public async Task ExecuteQueuesEligibleUniqueActionsAndRejectsInvalidSelections()
    {
        var queries = Substitute.For<IControlPlaneQueryService>();
        var commands = Substitute.For<IControlPlaneCommandService>();
        var eligible = Action();
        var completed = Action(status: ControlPlaneActionStatus.Completed);
        var replayed = Action(replayActionId: Ulid.NewUlid());
        SetupAction(queries, eligible);
        SetupAction(queries, completed);
        SetupAction(queries, replayed);
        queries.GetActionAsync(Arg.Is<Ulid>(id => id != eligible.ActionId && id != completed.ActionId && id != replayed.ActionId), Arg.Any<CancellationToken>())
            .Returns((ControlPlaneActionSummary)null);
        ControlPlaneCommandEnvelope scheduled = null;
        commands.ScheduleAsync(Arg.Any<ControlPlaneCommandEnvelope>(), Arg.Any<CancellationToken>())
            .Returns(call => scheduled = call.Arg<ControlPlaneCommandEnvelope>());
        var workbench = Create(queries, commands, maximumBatchSize: 5);
        var missing = Ulid.NewUlid();

        var batch = await workbench.ExecuteAsync(new(
            [eligible.ActionId, eligible.ActionId, completed.ActionId, replayed.ActionId, missing],
            "operator", "fixed downstream", false, Now.AddMinutes(10)));

        Assert.Equal(4, batch.Items.Count);
        Assert.Equal(1, batch.Queued);
        Assert.Equal(3, batch.Rejected);
        Assert.Equal(0, batch.Completed);
        Assert.Equal(0, batch.Failed);
        Assert.Equal("operator", batch.RequestedBy);
        Assert.Equal("fixed downstream", batch.Reason);
        var queued = batch.Items.Single(item => item.Status == MuleRecoveryBatchItemStatus.Queued);
        Assert.Equal(eligible.ActionId, queued.ActionId);
        Assert.NotNull(queued.CommandId);
        await commands.Received(1).ScheduleAsync(
            Arg.Is<ControlPlaneCommandEnvelope>(command =>
                command.Kind == ControlPlaneCommandKind.ReplayAction
                && command.ServiceId == eligible.ServiceId
                && command.Environment == eligible.Environment
                && command.RequestedBy == "operator"
                && command.Reason == "fixed downstream"),
            Arg.Any<CancellationToken>());
        Assert.NotNull(scheduled);
        var replay = JsonSerializer.Deserialize<ReplayActionCommand>(scheduled.Payload);
        Assert.Equal(eligible.ActionId, replay.ActionId);
        Assert.Equal(Now.AddMinutes(10), replay.ScheduleOnUtc);
        Assert.False(replay.AllowParallelReplay);
        var refreshed = await workbench.GetBatchAsync(batch.BatchId);
        Assert.Equal(3, refreshed.Rejected);

        var parallel = await workbench.ExecuteAsync(new([replayed.ActionId], "operator", AllowParallelReplay: true));
        Assert.Equal(1, parallel.Queued);

        await Assert.ThrowsAsync<ArgumentNullException>(async () => await workbench.ExecuteAsync(null));
        await Assert.ThrowsAsync<ArgumentException>(async () => await workbench.ExecuteAsync(new([], "operator")));
        await Assert.ThrowsAsync<ArgumentException>(async () => await workbench.ExecuteAsync(new([eligible.ActionId], " ")));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () => await workbench.ExecuteAsync(new(
            Enumerable.Range(0, 6).Select(_ => Ulid.NewUlid()).ToArray(), "operator")));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await workbench.ExecuteAsync(
            new([eligible.ActionId], "operator"), new CancellationToken(true)));
    }

    [Fact]
    public async Task BatchesRefreshCommandResultsReturnRecentAndRespectRetention()
    {
        var queries = Substitute.For<IControlPlaneQueryService>();
        var commands = Substitute.For<IControlPlaneCommandService>();
        var clock = new MutableTimeProvider();
        var firstAction = Action();
        var secondAction = Action();
        var thirdAction = Action();
        SetupAction(queries, firstAction);
        SetupAction(queries, secondAction);
        SetupAction(queries, thirdAction);
        commands.ScheduleAsync(Arg.Any<ControlPlaneCommandEnvelope>(), Arg.Any<CancellationToken>())
            .Returns(call => call.Arg<ControlPlaneCommandEnvelope>());
        var workbench = Create(queries, commands, maximumTrackedBatches: 1, timeProvider: clock);
        var first = await workbench.ExecuteAsync(new([firstAction.ActionId], "operator"));
        var pending = await workbench.GetBatchAsync(first.BatchId);
        Assert.Equal(first.BatchId, pending.BatchId);
        Assert.Equal(1, pending.Queued);
        commands.GetResultAsync(first.Items.Single().CommandId!.Value, Arg.Any<CancellationToken>())
            .Returns(new ControlPlaneCommandResult
            {
                CommandId = first.Items.Single().CommandId!.Value,
                Status = ControlPlaneCommandStatus.Completed,
                Agent = Identity(),
                Message = "replayed"
            });
        var completed = await workbench.GetBatchAsync(first.BatchId);
        Assert.Equal(1, completed.Completed);
        Assert.Equal("replayed", completed.Items.Single().Message);

        clock.Advance(TimeSpan.FromMinutes(1));
        var second = await workbench.ExecuteAsync(new([secondAction.ActionId, thirdAction.ActionId], "operator"));
        var secondCommand = second.Items.First().CommandId!.Value;
        commands.GetResultAsync(secondCommand, Arg.Any<CancellationToken>())
            .Returns(new ControlPlaneCommandResult
            {
                CommandId = secondCommand,
                Status = ControlPlaneCommandStatus.Rejected,
                Agent = Identity(),
                ErrorCode = "replay_conflict"
            });
        var thirdCommand = second.Items.Last().CommandId!.Value;
        commands.GetResultAsync(thirdCommand, Arg.Any<CancellationToken>())
            .Returns(new ControlPlaneCommandResult
            {
                CommandId = thirdCommand,
                Status = ControlPlaneCommandStatus.Rejected,
                Agent = Identity()
            });
        var recent = await workbench.GetRecentBatchesAsync();

        var failed = Assert.Single(recent);
        Assert.Equal(second.BatchId, failed.BatchId);
        Assert.Equal(2, failed.Failed);
        Assert.Contains(failed.Items, item => item.Message == "replay_conflict");
        Assert.Contains(failed.Items, item => item.Message == "Rejected");
        Assert.Null(await workbench.GetBatchAsync(first.BatchId));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await workbench.GetRecentBatchesAsync(new CancellationToken(true)));
    }

    [Fact]
    public void RegistrationAndGuardsExposeAnOptionalControlPlaneModule()
    {
        var services = new ServiceCollection();
        services.AddSingleton(Substitute.For<IControlPlaneQueryService>());
        services.AddSingleton(Substitute.For<IControlPlaneCommandService>());
        services.AddMuleControlPlane(builder => builder.UseMuleRecoveryWorkbench(options =>
            options.MaximumBatchSize = 42));
        using var provider = services.BuildServiceProvider();

        Assert.IsType<MuleRecoveryWorkbench>(provider.GetRequiredService<IMuleRecoveryWorkbench>());
        Assert.Equal(42, provider.GetRequiredService<IOptions<MuleRecoveryWorkbenchOptions>>().Value.MaximumBatchSize);
        var module = Assert.Single(provider.GetServices<IControlPlaneModule>());
        Assert.Equal("Mule Recovery Workbench", module.Name);
        Assert.Empty(module.EventTypes);
        Assert.Contains(ControlPlaneCommandKind.ReplayAction, module.CommandKinds);
        Assert.Throws<ArgumentNullException>(() => MuleRecoveryControlPlaneRegistrationExtensions.UseMuleRecoveryWorkbench(null));

        var queries = Substitute.For<IControlPlaneQueryService>();
        var commands = Substitute.For<IControlPlaneCommandService>();
        var options = Options.Create(new MuleRecoveryWorkbenchOptions());
        var time = new MutableTimeProvider();
        var batches = new MuleRecoveryBatchStore(options);
        Assert.Throws<ArgumentNullException>(() => new MuleRecoveryWorkbench(null, commands, options, time, batches));
        Assert.Throws<ArgumentNullException>(() => new MuleRecoveryWorkbench(queries, null, options, time, batches));
        Assert.Throws<ArgumentNullException>(() => new MuleRecoveryWorkbench(queries, commands, null, time, batches));
        Assert.Throws<ArgumentNullException>(() => new MuleRecoveryWorkbench(queries, commands, options, null, batches));
        Assert.Throws<ArgumentNullException>(() => new MuleRecoveryWorkbench(queries, commands, options, time, null));
        Assert.Throws<ArgumentNullException>(() => new MuleRecoveryBatchStore(null));
    }

    private static MuleRecoveryWorkbench Create(
        IControlPlaneQueryService queries,
        IControlPlaneCommandService commands = null,
        int maximumPreviewSize = 500,
        int maximumBatchSize = 500,
        int maximumTrackedBatches = 100,
        TimeProvider timeProvider = null) => new(
        queries,
        commands ?? Substitute.For<IControlPlaneCommandService>(),
        Options.Create(new MuleRecoveryWorkbenchOptions
        {
            MaximumPreviewSize = maximumPreviewSize,
            MaximumBatchSize = maximumBatchSize,
            MaximumTrackedBatches = maximumTrackedBatches
        }),
        timeProvider ?? new MutableTimeProvider(),
        new MuleRecoveryBatchStore(Options.Create(new MuleRecoveryWorkbenchOptions
        {
            MaximumPreviewSize = maximumPreviewSize,
            MaximumBatchSize = maximumBatchSize,
            MaximumTrackedBatches = maximumTrackedBatches
        })));

    private static void SetupAction(IControlPlaneQueryService queries, ControlPlaneActionSummary action)
        => queries.GetActionAsync(action.ActionId, Arg.Any<CancellationToken>()).Returns(action);

    private static ControlPlaneActionSummary Action(
        string error = "System.InvalidOperationException: declined",
        ControlPlaneActionStatus status = ControlPlaneActionStatus.Failed,
        Ulid? replayActionId = null) => new()
    {
        ActionId = Ulid.NewUlid(),
        ServiceId = ServiceId.From("orders"),
        Environment = EnvironmentId.From("test"),
        InstanceId = InstanceId.From("orders-1"),
        ActionKey = ActionKey.From("billing.capture.v1"),
        Lane = "billing",
        TraceId = "trace-42",
        CorrelationId = "invoice-42",
        Attempts = 3,
        LastError = error,
        OperationalStatus = status,
        Status = status == ControlPlaneActionStatus.Failed ? DurableActionStatus.Failed : DurableActionStatus.Completed,
        TerminalOnUtc = Now,
        ReplayActionId = replayActionId
    };

    private static ControlPlaneAgentIdentity Identity() => new()
    {
        ServiceId = ServiceId.From("orders"),
        Environment = EnvironmentId.From("test"),
        InstanceId = InstanceId.From("orders-1"),
        ApplicationVersion = "4.0.0"
    };

    private sealed class MutableTimeProvider : TimeProvider
    {
        private DateTimeOffset _now = Now;
        public override DateTimeOffset GetUtcNow() => _now;
        public void Advance(TimeSpan value) => _now = _now.Add(value);
    }
}
