namespace Mule.ExecutionPlans.Tests;

using Microsoft.Extensions.Options;
using Mule.ExecutionPlans;
using Mule.Lifecycle;
using NSubstitute;

public sealed class ExecutionPlanClientTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 27, 20, 0, 0, TimeSpan.Zero);
    private static readonly ExecutionPlanKey PlanKey = ExecutionPlanKey.From("orders.fulfillment.v1");
    private static readonly ExecutionPlanStepKey StepKey = ExecutionPlanStepKey.From("reserve");
    private static readonly ActionKey ActionKey = ActionKey.From("orders.reserve.v1");

    [Fact]
    public async Task Start_Should_Persist_Configured_Plan_And_Signal_Dispatch()
    {
        var store = Substitute.For<IMuleExecutionPlanStore>();
        var payloads = Substitute.For<IMulePayloadPipeline>();
        payloads.SerializeAsync(ActionKey, Arg.Any<object>(), 3, Arg.Any<CancellationToken>())
            .Returns(new MuleSerializedPayload("{\"order\":42}", "orders.request.v3", 3));
        MuleExecutionPlan savedPlan = null;
        IReadOnlyCollection<MuleExecutionPlanStep> savedSteps = null;
        store.AddAsync(Arg.Any<MuleExecutionPlan>(), Arg.Any<IReadOnlyCollection<MuleExecutionPlanStep>>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                savedPlan = call.ArgAt<MuleExecutionPlan>(0);
                savedSteps = call.ArgAt<IReadOnlyCollection<MuleExecutionPlanStep>>(1);
                return ValueTask.CompletedTask;
            });
        var signal = new MuleExecutionPlanSignal();
        var lifecycle = Substitute.For<IMuleLifecycleObserver>();
        lifecycle.OnEventAsync(Arg.Any<MuleLifecycleEvent>(), Arg.Any<CancellationToken>()).Returns(ValueTask.CompletedTask);
        var client = CreateClient(store, payloads, signal, lifecycle);

        var id = await client.StartAsync(
            PlanKey,
            plan => plan.Step(StepKey, ActionKey, new Request(42), options =>
            {
                options.Lane = "orders";
                options.PayloadVersion = 3;
            }),
            options =>
            {
                options.CorrelationId = "order-42";
                options.Tenant = TenantKey.From("north");
                options.Resource = ResourceKey.From("order-42");
                options.FailureMode = MuleExecutionPlanFailureMode.ContinueIndependentBranches;
            });

        Assert.Equal(id, savedPlan.Id);
        Assert.Equal("order-42", savedPlan.CorrelationId);
        Assert.Equal("north", savedPlan.Tenant?.Value);
        Assert.Equal("order-42", savedPlan.Resource?.Value);
        Assert.Equal(MuleExecutionPlanFailureMode.ContinueIndependentBranches, savedPlan.FailureMode);
        var step = Assert.Single(savedSteps);
        Assert.Equal("orders", step.Lane);
        Assert.Equal(3, step.PayloadVersion);
        Assert.Equal("{\"order\":42}", step.Payload);
        Assert.Equal("orders.request.v3", step.PayloadType);
        Assert.Equal(typeof(Request).AssemblyQualifiedName, step.PayloadClrType);
        Assert.Equal(id, await signal.WaitAsync(TimeSpan.FromMilliseconds(10), default));
        await lifecycle.Received(1).OnEventAsync(
            Arg.Is<MuleLifecycleEvent>(x => x.Kind == MuleLifecycleEventKind.ExecutionPlanChanged),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Start_Should_Generate_Correlation_And_Validate_Arguments()
    {
        var store = Substitute.For<IMuleExecutionPlanStore>();
        var payloads = Substitute.For<IMulePayloadPipeline>();
        payloads.SerializeAsync(Arg.Any<ActionKey>(), Arg.Any<object>(), Arg.Any<int>(), Arg.Any<CancellationToken>())
            .Returns(new MuleSerializedPayload("{}", typeof(Request).AssemblyQualifiedName!, 1));
        MuleExecutionPlan saved = null;
        store.AddAsync(Arg.Any<MuleExecutionPlan>(), Arg.Any<IReadOnlyCollection<MuleExecutionPlanStep>>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                saved = call.ArgAt<MuleExecutionPlan>(0);
                return ValueTask.CompletedTask;
            });
        var client = CreateClient(store, payloads, new MuleExecutionPlanSignal(), Substitute.For<IMuleLifecycleObserver>());

        await Assert.ThrowsAsync<ArgumentException>(async () => await client.StartAsync(default, _ => { }));
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await client.StartAsync(PlanKey, null));
        await client.StartAsync(PlanKey, plan => plan.Step(StepKey, ActionKey, new Request(1)));

        Assert.StartsWith("plan-", saved.CorrelationId, StringComparison.Ordinal);
        Assert.Null(saved.Tenant);
        Assert.Null(saved.Resource);
    }

    [Fact]
    public async Task Cancel_Should_Cancel_Active_Actions_And_Publish_The_Plan()
    {
        var store = Substitute.For<IMuleExecutionPlanStore>();
        var actionId = Ulid.NewUlid();
        var planId = Ulid.NewUlid();
        store.CancelAsync(planId, "operator", Now, Arg.Any<CancellationToken>())
            .Returns(new[] { actionId });
        store.GetAsync(planId, Arg.Any<CancellationToken>()).Returns(new MuleExecutionPlanSnapshot
        {
            Plan = new MuleExecutionPlan
            {
                Id = planId, Key = PlanKey, Status = MuleExecutionPlanStatus.Cancelled,
                CorrelationId = "order-42", UpdatedOnUtc = Now
            }
        });
        var cancellation = Substitute.For<IMuleCancellationService>();
        var lifecycle = Substitute.For<IMuleLifecycleObserver>();
        var client = CreateClient(store, Substitute.For<IMulePayloadPipeline>(), new MuleExecutionPlanSignal(), lifecycle, cancellation);

        Assert.True(await client.CancelAsync(planId, "operator"));
        await cancellation.Received(1).CancelAsync(actionId, Arg.Any<CancellationToken>());
        await lifecycle.Received(1).OnEventAsync(
            Arg.Is<MuleLifecycleEvent>(x => x.Kind == MuleLifecycleEventKind.ExecutionPlanChanged),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Cancel_And_Get_Should_Reject_Invalid_Ids_And_Report_Missing_Plans()
    {
        var store = Substitute.For<IMuleExecutionPlanStore>();
        var client = CreateClient(store, Substitute.For<IMulePayloadPipeline>(), new MuleExecutionPlanSignal(), Substitute.For<IMuleLifecycleObserver>());
        var id = Ulid.NewUlid();
        store.GetAsync(id, Arg.Any<CancellationToken>()).Returns((MuleExecutionPlanSnapshot)null);

        await Assert.ThrowsAsync<ArgumentException>(async () => await client.CancelAsync(Ulid.Empty));
        Assert.Throws<ArgumentException>(() => client.GetAsync(Ulid.Empty));
        Assert.False(await client.CancelAsync(id));
        Assert.Null(await client.GetAsync(id));
    }

    [Fact]
    public void Constructor_Should_Reject_Each_Missing_Dependency()
    {
        var store = Substitute.For<IMuleExecutionPlanStore>();
        var payloads = Substitute.For<IMulePayloadPipeline>();
        var cancellation = Substitute.For<IMuleCancellationService>();
        var signal = new MuleExecutionPlanSignal();
        var engine = CreateEngine(store, signal, Substitute.For<IMuleLifecycleObserver>());
        var time = new FixedTimeProvider();

        Assert.Throws<ArgumentNullException>(() => new MuleExecutionPlanClient(null, payloads, cancellation, engine, signal, time));
        Assert.Throws<ArgumentNullException>(() => new MuleExecutionPlanClient(store, null, cancellation, engine, signal, time));
        Assert.Throws<ArgumentNullException>(() => new MuleExecutionPlanClient(store, payloads, null, engine, signal, time));
        Assert.Throws<ArgumentNullException>(() => new MuleExecutionPlanClient(store, payloads, cancellation, null, signal, time));
        Assert.Throws<ArgumentNullException>(() => new MuleExecutionPlanClient(store, payloads, cancellation, engine, null, time));
        Assert.Throws<ArgumentNullException>(() => new MuleExecutionPlanClient(store, payloads, cancellation, engine, signal, null));
    }

    private static MuleExecutionPlanClient CreateClient(
        IMuleExecutionPlanStore store,
        IMulePayloadPipeline payloads,
        MuleExecutionPlanSignal signal,
        IMuleLifecycleObserver lifecycle,
        IMuleCancellationService cancellation = null)
        => new(store, payloads, cancellation ?? Substitute.For<IMuleCancellationService>(),
            CreateEngine(store, signal, lifecycle), signal, new FixedTimeProvider());

    private static MuleExecutionPlanEngine CreateEngine(
        IMuleExecutionPlanStore store,
        MuleExecutionPlanSignal signal,
        IMuleLifecycleObserver lifecycle)
        => new(store, Substitute.For<IMuleClient>(), Substitute.For<IMuleExecutionStorage>(),
            Substitute.For<IMulePayloadPipeline>(), lifecycle, signal,
            Options.Create(new MuleExecutionPlansOptions()), new FixedTimeProvider());

    private sealed record Request(int Order);

    private sealed class FixedTimeProvider : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => Now;
    }
}
