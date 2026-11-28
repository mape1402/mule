namespace Mule.ExecutionPlans.Tests;

using Microsoft.Extensions.Options;
using Mule.ExecutionPlans;
using Mule.Lifecycle;
using NSubstitute;

public sealed class ExecutionPlanEngineTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 27, 20, 0, 0, TimeSpan.Zero);
    private static readonly ExecutionPlanKey PlanKey = ExecutionPlanKey.From("orders.v1");
    private static readonly ExecutionPlanStepKey StepKey = ExecutionPlanStepKey.From("reserve");
    private static readonly ActionKey ActionKey = ActionKey.From("orders.reserve.v1");

    [Theory]
    [InlineData(DurableActionStatus.Completed, MuleExecutionPlanStepStatus.Completed)]
    [InlineData(DurableActionStatus.Failed, MuleExecutionPlanStepStatus.Failed)]
    [InlineData(DurableActionStatus.Cancelled, MuleExecutionPlanStepStatus.Cancelled)]
    public async Task Recovery_Should_Reconcile_Terminal_Action_Status(
        DurableActionStatus actionStatus,
        MuleExecutionPlanStepStatus expected)
    {
        var actionId = Ulid.NewUlid();
        var (plan, step) = Enqueued(actionId);
        var store = Substitute.For<IMuleExecutionPlanStore>();
        store.GetAsync(plan.Id, Arg.Any<CancellationToken>()).Returns(
            Snapshot(plan, step),
            Snapshot(new MuleExecutionPlan { Id = plan.Id, Key = PlanKey, Status = MuleExecutionPlanStatus.Completed }));
        store.ApplyActionStatusAsync(actionId, expected, "failure", Now, Arg.Any<CancellationToken>())
            .Returns(new MuleExecutionPlanTransition
            {
                Changed = true,
                Plan = new MuleExecutionPlan
                {
                    Id = plan.Id, Key = PlanKey, Status = MuleExecutionPlanStatus.Completed,
                    CorrelationId = "order-42", UpdatedOnUtc = Now
                },
                Step = new MuleExecutionPlanStep
                {
                    Id = step.Id, PlanId = plan.Id, Key = StepKey, ActionKey = ActionKey,
                    ActionId = actionId, Status = expected, UpdatedOnUtc = Now
                }
            });
        var actions = Substitute.For<IMuleExecutionStorage>();
        actions.FindActionAsync(actionId, Arg.Any<CancellationToken>()).Returns(new DurableAction
        {
            Id = actionId, Status = actionStatus, LastError = "failure"
        });
        var lifecycle = Substitute.For<IMuleLifecycleObserver>();
        var engine = CreateEngine(store, actions: actions, lifecycle: lifecycle);

        await engine.AdvanceAsync(plan.Id, default);

        await store.Received(1).ApplyActionStatusAsync(actionId, expected, "failure", Now, Arg.Any<CancellationToken>());
        await lifecycle.Received(2).OnEventAsync(Arg.Any<MuleLifecycleEvent>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Recovery_Should_Ignore_Missing_And_Nonterminal_Actions()
    {
        var missingId = Ulid.NewUlid();
        var activeId = Ulid.NewUlid();
        var plan = Plan();
        var missing = Step(plan.Id, missingId);
        var active = Step(plan.Id, activeId);
        var store = Substitute.For<IMuleExecutionPlanStore>();
        store.GetAsync(plan.Id, Arg.Any<CancellationToken>()).Returns(Snapshot(plan, missing, active));
        store.ClaimReadyStepsAsync(plan.Id, Arg.Any<Ulid>(), Arg.Any<int>(), Arg.Any<DateTimeOffset>(), Now, Arg.Any<CancellationToken>())
            .Returns(Array.Empty<MuleExecutionPlanStep>());
        var actions = Substitute.For<IMuleExecutionStorage>();
        actions.FindActionAsync(missingId, Arg.Any<CancellationToken>()).Returns((DurableAction)null);
        actions.FindActionAsync(activeId, Arg.Any<CancellationToken>()).Returns(new DurableAction
        {
            Id = activeId, Status = DurableActionStatus.Locked
        });
        var engine = CreateEngine(store, actions: actions);

        await engine.AdvanceAsync(plan.Id, default);

        await store.DidNotReceive().ApplyActionStatusAsync(
            Arg.Any<Ulid>(), Arg.Any<MuleExecutionPlanStepStatus>(), Arg.Any<string>(),
            Arg.Any<DateTimeOffset>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Advance_Should_Ignore_Missing_And_Terminal_Plans()
    {
        var store = Substitute.For<IMuleExecutionPlanStore>();
        var missing = Ulid.NewUlid();
        var terminal = Ulid.NewUlid();
        store.GetAsync(missing, Arg.Any<CancellationToken>()).Returns((MuleExecutionPlanSnapshot)null);
        store.GetAsync(terminal, Arg.Any<CancellationToken>()).Returns(Snapshot(new MuleExecutionPlan
        {
            Id = terminal, Key = PlanKey, Status = MuleExecutionPlanStatus.Failed
        }));
        var engine = CreateEngine(store);

        await engine.AdvanceAsync(missing, default);
        await engine.AdvanceAsync(terminal, default);

        await store.DidNotReceive().ClaimReadyStepsAsync(
            Arg.Any<Ulid>(), Arg.Any<Ulid>(), Arg.Any<int>(), Arg.Any<DateTimeOffset>(),
            Arg.Any<DateTimeOffset>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Advance_Should_Stop_When_Plan_Disappears_During_Reconciliation()
    {
        var plan = Plan();
        var store = Substitute.For<IMuleExecutionPlanStore>();
        store.GetAsync(plan.Id, Arg.Any<CancellationToken>()).Returns(
            Snapshot(plan),
            (MuleExecutionPlanSnapshot)null);
        var engine = CreateEngine(store);

        await engine.AdvanceAsync(plan.Id, default);

        await store.DidNotReceive().ClaimReadyStepsAsync(
            Arg.Any<Ulid>(), Arg.Any<Ulid>(), Arg.Any<int>(), Arg.Any<DateTimeOffset>(),
            Arg.Any<DateTimeOffset>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Dispatch_Failure_Should_Release_Lease_Without_Hot_Loop()
    {
        var plan = Plan();
        var step = new MuleExecutionPlanStep
        {
            PlanId = plan.Id, Key = StepKey, ActionKey = ActionKey, Status = MuleExecutionPlanStepStatus.Dispatching,
            Payload = "{}", PayloadType = "orders.request.v1", PayloadClrType = "missing.payload.type",
            UpdatedOnUtc = Now
        };
        var store = Substitute.For<IMuleExecutionPlanStore>();
        store.GetAsync(plan.Id, Arg.Any<CancellationToken>()).Returns(Snapshot(plan));
        store.ClaimReadyStepsAsync(plan.Id, Arg.Any<Ulid>(), 1, Now.AddMinutes(1), Now, Arg.Any<CancellationToken>())
            .Returns(new[] { step });
        var signal = new MuleExecutionPlanSignal();
        var engine = CreateEngine(store, signal: signal, options: new MuleExecutionPlansOptions
        {
            DispatchBatchSize = 1,
            DispatchLockDuration = TimeSpan.Zero
        });

        await engine.AdvanceAsync(plan.Id, default);

        await store.Received(1).ReleaseDispatchAsync(
            step.Id, Arg.Any<Ulid>(), Arg.Is<string>(x => !string.IsNullOrWhiteSpace(x)), Now, Arg.Any<CancellationToken>());
        Assert.Equal(plan.Id, await signal.WaitAsync(TimeSpan.FromMilliseconds(10), default));
        Assert.Null(await signal.WaitAsync(TimeSpan.FromMilliseconds(10), default));
    }

    [Fact]
    public async Task Dispatch_Should_Propagate_Host_Cancellation()
    {
        var plan = Plan();
        var step = new MuleExecutionPlanStep
        {
            PlanId = plan.Id, Key = StepKey, ActionKey = ActionKey, Status = MuleExecutionPlanStepStatus.Dispatching,
            Payload = "{}", PayloadType = "orders.request.v1",
            PayloadClrType = typeof(object).AssemblyQualifiedName!, UpdatedOnUtc = Now
        };
        var store = Substitute.For<IMuleExecutionPlanStore>();
        store.GetAsync(plan.Id, Arg.Any<CancellationToken>()).Returns(Snapshot(plan));
        store.ClaimReadyStepsAsync(plan.Id, Arg.Any<Ulid>(), Arg.Any<int>(), Arg.Any<DateTimeOffset>(), Now, Arg.Any<CancellationToken>())
            .Returns(new[] { step });
        var payloads = Substitute.For<IMulePayloadPipeline>();
        payloads.DeserializeAsync(Arg.Any<DurableAction>(), typeof(object), Arg.Any<CancellationToken>())
            .Returns(_ => throw new OperationCanceledException());
        var engine = CreateEngine(store, payloads: payloads);
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await engine.AdvanceAsync(plan.Id, cancellation.Token));
        await store.DidNotReceive().ReleaseDispatchAsync(
            Arg.Any<Ulid>(), Arg.Any<Ulid>(), Arg.Any<string>(), Arg.Any<DateTimeOffset>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Action_Transition_Should_Publish_Only_Changes_And_Signal_Running_Plans()
    {
        var actionId = Ulid.NewUlid();
        var plan = Plan();
        var step = new MuleExecutionPlanStep
        {
            PlanId = plan.Id, Key = StepKey, ActionKey = ActionKey,
            Status = MuleExecutionPlanStepStatus.Completed, UpdatedOnUtc = Now
        };
        var store = Substitute.For<IMuleExecutionPlanStore>();
        store.ApplyActionStatusAsync(actionId, MuleExecutionPlanStepStatus.Completed, null, Now, Arg.Any<CancellationToken>())
            .Returns(
                new MuleExecutionPlanTransition(),
                new MuleExecutionPlanTransition { Changed = true, Plan = plan, Step = step });
        var signal = new MuleExecutionPlanSignal();
        var lifecycle = Substitute.For<IMuleLifecycleObserver>();
        var engine = CreateEngine(store, signal: signal, lifecycle: lifecycle);

        await engine.ApplyActionStatusAsync(actionId, MuleExecutionPlanStepStatus.Completed, null, Now, default);
        await lifecycle.DidNotReceive().OnEventAsync(Arg.Any<MuleLifecycleEvent>(), Arg.Any<CancellationToken>());
        await engine.ApplyActionStatusAsync(actionId, MuleExecutionPlanStepStatus.Completed, null, Now, default);

        await lifecycle.Received(2).OnEventAsync(Arg.Any<MuleLifecycleEvent>(), Arg.Any<CancellationToken>());
        Assert.Equal(plan.Id, await signal.WaitAsync(TimeSpan.FromMilliseconds(10), default));
        await lifecycle.Received().OnEventAsync(
            Arg.Is<MuleLifecycleEvent>(x =>
                x.Kind == MuleLifecycleEventKind.ExecutionPlanStepChanged && x.ActionId == Ulid.Empty),
            Arg.Any<CancellationToken>());
    }

    private static MuleExecutionPlanEngine CreateEngine(
        IMuleExecutionPlanStore store,
        IMuleExecutionStorage actions = null,
        IMulePayloadPipeline payloads = null,
        MuleExecutionPlanSignal signal = null,
        IMuleLifecycleObserver lifecycle = null,
        MuleExecutionPlansOptions options = null)
    {
        lifecycle ??= Substitute.For<IMuleLifecycleObserver>();
        lifecycle.OnEventAsync(Arg.Any<MuleLifecycleEvent>(), Arg.Any<CancellationToken>()).Returns(ValueTask.CompletedTask);
        return new MuleExecutionPlanEngine(
            store,
            Substitute.For<IMuleClient>(),
            actions ?? Substitute.For<IMuleExecutionStorage>(),
            payloads ?? Substitute.For<IMulePayloadPipeline>(),
            lifecycle,
            signal ?? new MuleExecutionPlanSignal(),
            Options.Create(options ?? new MuleExecutionPlansOptions()),
            new FixedTimeProvider());
    }

    private static MuleExecutionPlan Plan() => new()
    {
        Key = PlanKey, Status = MuleExecutionPlanStatus.Running,
        CorrelationId = "order-42", UpdatedOnUtc = Now
    };

    private static MuleExecutionPlanStep Step(Ulid planId, Ulid actionId) => new()
    {
        PlanId = planId, Key = StepKey, ActionKey = ActionKey, ActionId = actionId,
        Status = MuleExecutionPlanStepStatus.Enqueued, UpdatedOnUtc = Now
    };

    private static (MuleExecutionPlan Plan, MuleExecutionPlanStep Step) Enqueued(Ulid actionId)
    {
        var plan = Plan();
        return (plan, Step(plan.Id, actionId));
    }

    private static MuleExecutionPlanSnapshot Snapshot(MuleExecutionPlan plan, params MuleExecutionPlanStep[] steps)
        => new() { Plan = plan, Steps = steps };

    private sealed class FixedTimeProvider : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => Now;
    }
}
