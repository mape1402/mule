namespace Mule.ExecutionPlans.Tests;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using System.Reflection;
using Mule.Configuration;
using Mule.ExecutionPlans;
using Mule.InMemory;
using Mule.Lifecycle;
using NSubstitute;

public sealed class MuleExecutionPlanTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 27, 20, 0, 0, TimeSpan.Zero);
    private static readonly ExecutionPlanKey PlanKey = ExecutionPlanKey.From("orders.fulfillment.v1");
    private static readonly ExecutionPlanStepKey Reserve = ExecutionPlanStepKey.From("reserve");
    private static readonly ExecutionPlanStepKey Capture = ExecutionPlanStepKey.From("capture");
    private static readonly ActionKey Action = ActionKey.From("tests.plan.action.v1");

    [Fact]
    public void Keys_Should_Validate_And_Compare_Explicit_Values()
    {
        Assert.Equal(PlanKey, ExecutionPlanKey.From(PlanKey.Value));
        Assert.Equal(PlanKey.GetHashCode(), ExecutionPlanKey.From(PlanKey.Value).GetHashCode());
        Assert.Equal(PlanKey.Value, PlanKey.ToString());
        Assert.True(PlanKey == ExecutionPlanKey.From(PlanKey.Value));
        Assert.False(PlanKey != ExecutionPlanKey.From(PlanKey.Value));
        Assert.True(PlanKey.Equals((object)ExecutionPlanKey.From(PlanKey.Value)));
        Assert.False(PlanKey.Equals((object)"wrong"));
        Assert.NotEqual(PlanKey, ExecutionPlanKey.From("other"));
        Assert.Equal(Reserve, ExecutionPlanStepKey.From("reserve"));
        Assert.Equal(Reserve.GetHashCode(), ExecutionPlanStepKey.From("reserve").GetHashCode());
        Assert.Equal("reserve", Reserve.ToString());
        Assert.True(Reserve == ExecutionPlanStepKey.From("reserve"));
        Assert.False(Reserve != ExecutionPlanStepKey.From("reserve"));
        Assert.True(Reserve.Equals((object)ExecutionPlanStepKey.From("reserve")));
        Assert.False(Reserve.Equals((object)"wrong"));
        Assert.NotEqual(Reserve, Capture);

        foreach (var value in new[] { null, "", " ", "invalid key", new string('x', 257) })
            Assert.Throws<ArgumentException>(() => ExecutionPlanKey.From(value));
        foreach (var value in new[] { null, "", " ", "invalid key", new string('x', 129) })
            Assert.Throws<ArgumentException>(() => ExecutionPlanStepKey.From(value));
        Assert.Equal(default(ExecutionPlanKey).GetHashCode(), default(ExecutionPlanKey).GetHashCode());
        Assert.Equal(default(ExecutionPlanStepKey).GetHashCode(), default(ExecutionPlanStepKey).GetHashCode());
        var planHash = typeof(ExecutionPlanKey).GetMethod(nameof(GetHashCode))!;
        var stepHash = typeof(ExecutionPlanStepKey).GetMethod(nameof(GetHashCode))!;
        Assert.Equal(PlanKey.GetHashCode(), planHash.Invoke(PlanKey, null));
        Assert.Equal(default(ExecutionPlanKey).GetHashCode(), planHash.Invoke(default(ExecutionPlanKey), null));
        Assert.Equal(Reserve.GetHashCode(), stepHash.Invoke(Reserve, null));
        Assert.Equal(default(ExecutionPlanStepKey).GetHashCode(), stepHash.Invoke(default(ExecutionPlanStepKey), null));
    }

    [Fact]
    public void Builder_Should_Create_Dag_And_Reject_Invalid_Definitions()
    {
        var builder = new MuleExecutionPlanBuilder()
            .Step(Reserve, Action, new Request("reserve"), options =>
            {
                options.Lane = "orders";
                options.PayloadVersion = 2;
            })
            .Step(Capture, Action, new Request("capture"), Reserve);
        var steps = builder.Build().ToArray();
        Assert.Equal(2, steps.Length);
        Assert.Equal("orders", steps[0].Options.Lane);
        Assert.Equal(2, steps[0].Options.PayloadVersion);
        Assert.Equal(Reserve, Assert.Single(steps[1].DependsOn));

        Assert.Throws<InvalidOperationException>(() => new MuleExecutionPlanBuilder().Build());
        Assert.Throws<ArgumentException>(() => new MuleExecutionPlanBuilder().Step(default, Action, new Request("x")));
        Assert.Throws<ArgumentException>(() => new MuleExecutionPlanBuilder().Step(Reserve, default, new Request("x")));
        Assert.Throws<ArgumentNullException>(() => new MuleExecutionPlanBuilder().Step<Request>(Reserve, Action, null));
        Assert.Throws<ArgumentOutOfRangeException>(() => new MuleExecutionPlanBuilder()
            .Step(Reserve, Action, new Request("x"), options => options.PayloadVersion = -1));
        Assert.Throws<InvalidOperationException>(() => new MuleExecutionPlanBuilder()
            .Step(Reserve, Action, new Request("one"))
            .Step(Reserve, Action, new Request("two"))
            .Build());
        Assert.Throws<InvalidOperationException>(() => new MuleExecutionPlanBuilder()
            .Step(Capture, Action, new Request("x"), Reserve)
            .Build());
        Assert.Throws<InvalidOperationException>(() => new MuleExecutionPlanBuilder()
            .Step(Reserve, Action, new Request("x"), Capture)
            .Step(Capture, Action, new Request("y"), Reserve)
            .Build());
        Assert.Single(new MuleExecutionPlanBuilder().Step(Reserve, Action, new Request("x"), null, null).Build());
    }

    [Fact]
    public async Task InMemoryStore_Should_Claim_Release_And_Complete_Dependency_Chain()
    {
        var store = new InMemoryMuleExecutionPlanStore();
        var (plan, steps) = Model();
        await store.AddAsync(plan, steps);
        var snapshot = await store.GetAsync(plan.Id);
        snapshot.Plan.Error = "changed";
        Assert.Null((await store.GetAsync(plan.Id)).Plan.Error);
        Assert.Single(await store.GetActivePlanIdsAsync());

        var token = Ulid.NewUlid();
        var roots = await store.ClaimReadyStepsAsync(plan.Id, token, 10, Now.AddMinutes(1), Now);
        var root = Assert.Single(roots);
        Assert.Equal(Reserve, root.Key);
        Assert.Null(await store.MarkEnqueuedAsync(root.Id, Ulid.NewUlid(), Ulid.NewUlid(), Now));
        await store.ReleaseDispatchAsync(root.Id, Ulid.NewUlid(), "ignored", Now);
        var actionId = Ulid.NewUlid();
        var enqueued = await store.MarkEnqueuedAsync(root.Id, token, actionId, Now);
        Assert.Equal(MuleExecutionPlanStepStatus.Enqueued, enqueued.Status);
        Assert.Empty(await store.ClaimReadyStepsAsync(plan.Id, Ulid.NewUlid(), 10, Now.AddMinutes(1), Now));
        Assert.False((await store.ApplyActionStatusAsync(Ulid.NewUlid(), MuleExecutionPlanStepStatus.Completed, null, Now)).Changed);

        var transition = await store.ApplyActionStatusAsync(actionId, MuleExecutionPlanStepStatus.Completed, null, Now);
        Assert.True(transition.Changed);
        Assert.Equal(MuleExecutionPlanStatus.Running, transition.Plan.Status);
        Assert.False((await store.ApplyActionStatusAsync(actionId, MuleExecutionPlanStepStatus.Completed, null, Now)).Changed);
        var child = Assert.Single(await store.ClaimReadyStepsAsync(plan.Id, token, 1, Now.AddMinutes(1), Now));
        await store.ReleaseDispatchAsync(child.Id, token, "retry", Now);
        var retried = Assert.Single(await store.ClaimReadyStepsAsync(plan.Id, token, 1, Now.AddMinutes(1), Now));
        var childAction = Ulid.NewUlid();
        await store.MarkEnqueuedAsync(retried.Id, token, childAction, Now);
        transition = await store.ApplyActionStatusAsync(childAction, MuleExecutionPlanStepStatus.Completed, null, Now);
        Assert.Equal(MuleExecutionPlanStatus.Completed, transition.Plan.Status);
        Assert.Empty(await store.GetActivePlanIdsAsync());
        Assert.Empty(await store.ClaimReadyStepsAsync(plan.Id, token, 1, Now, Now));
    }

    [Fact]
    public async Task InMemoryStore_Should_Reclaim_Expired_Dispatch_And_Apply_Failure_Modes()
    {
        var store = new InMemoryMuleExecutionPlanStore();
        var (plan, steps) = Model();
        await store.AddAsync(plan, steps);
        var firstToken = Ulid.NewUlid();
        var root = Assert.Single(await store.ClaimReadyStepsAsync(plan.Id, firstToken, 0, Now.AddSeconds(-1), Now));
        var secondToken = Ulid.NewUlid();
        root = Assert.Single(await store.ClaimReadyStepsAsync(plan.Id, secondToken, 1, Now.AddMinutes(1), Now));
        var actionId = Ulid.NewUlid();
        await store.MarkEnqueuedAsync(root.Id, secondToken, actionId, Now);
        var failed = await store.ApplyActionStatusAsync(actionId, MuleExecutionPlanStepStatus.Failed, "boom", Now);
        Assert.Equal(MuleExecutionPlanStatus.Failed, failed.Plan.Status);
        Assert.Equal(MuleExecutionPlanStepStatus.Skipped, (await store.GetAsync(plan.Id)).Steps.Single(x => x.Key == Capture).Status);

        var independent = Model(MuleExecutionPlanFailureMode.ContinueIndependentBranches, includeIndependent: true);
        await store.AddAsync(independent.Plan, independent.Steps);
        var claimed = await store.ClaimReadyStepsAsync(independent.Plan.Id, secondToken, 10, Now.AddMinutes(1), Now);
        var reserve = claimed.Single(x => x.Key == Reserve);
        var independentStep = claimed.Single(x => x.Key.Value == "notify");
        var reserveAction = Ulid.NewUlid();
        var notifyAction = Ulid.NewUlid();
        await store.MarkEnqueuedAsync(reserve.Id, secondToken, reserveAction, Now);
        await store.MarkEnqueuedAsync(independentStep.Id, secondToken, notifyAction, Now);
        var branchFailure = await store.ApplyActionStatusAsync(reserveAction, MuleExecutionPlanStepStatus.Failed, "reserve failed", Now);
        Assert.Equal(MuleExecutionPlanStatus.Running, branchFailure.Plan.Status);
        Assert.Equal(MuleExecutionPlanStepStatus.Skipped,
            (await store.GetAsync(independent.Plan.Id)).Steps.Single(x => x.Key == Capture).Status);
        var completed = await store.ApplyActionStatusAsync(notifyAction, MuleExecutionPlanStepStatus.Completed, null, Now);
        Assert.Equal(MuleExecutionPlanStatus.Failed, completed.Plan.Status);
    }

    [Fact]
    public async Task InMemoryStore_Should_Cancel_Once_And_Validate_Inputs()
    {
        var store = new InMemoryMuleExecutionPlanStore();
        var (plan, steps) = Model();
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await store.AddAsync(null, steps));
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await store.AddAsync(plan, null));
        await store.AddAsync(plan, steps);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await store.AddAsync(plan, steps));
        var token = Ulid.NewUlid();
        var root = Assert.Single(await store.ClaimReadyStepsAsync(plan.Id, token, 1, Now.AddMinutes(1), Now));
        var actionId = Ulid.NewUlid();
        await store.MarkEnqueuedAsync(root.Id, token, actionId, Now);
        var active = await store.CancelAsync(plan.Id, "operator", Now);
        Assert.Equal(actionId, Assert.Single(active));
        Assert.Empty(await store.CancelAsync(plan.Id, "again", Now));
        Assert.Empty(await store.CancelAsync(Ulid.NewUlid(), "missing", Now));
        Assert.Null(await store.GetAsync(Ulid.NewUlid()));
        var cancelled = await store.GetAsync(plan.Id);
        Assert.Equal(MuleExecutionPlanStatus.Cancelled, cancelled.Plan.Status);
        Assert.Equal(MuleExecutionPlanStepStatus.Skipped, cancelled.Steps.Single(x => x.Key == Capture).Status);
    }

    [Fact]
    public async Task InMemoryStore_Should_Ignore_Invalid_Lease_Transitions()
    {
        var store = new InMemoryMuleExecutionPlanStore();
        var (plan, steps) = Model();
        await store.AddAsync(plan, steps);
        var token = Ulid.NewUlid();
        var root = Assert.Single(await store.ClaimReadyStepsAsync(plan.Id, token, 1, Now.AddMinutes(1), Now));

        Assert.Empty(await store.ClaimReadyStepsAsync(plan.Id, Ulid.NewUlid(), 1, Now.AddMinutes(1), Now.AddSeconds(1)));
        Assert.Null(await store.MarkEnqueuedAsync(Ulid.NewUlid(), token, Ulid.NewUlid(), Now));
        await store.ReleaseDispatchAsync(Ulid.NewUlid(), token, "missing", Now);
        await store.ReleaseDispatchAsync(root.Id, Ulid.NewUlid(), "wrong token", Now);
        var actionId = Ulid.NewUlid();
        Assert.NotNull(await store.MarkEnqueuedAsync(root.Id, token, actionId, Now));
        Assert.Null(await store.MarkEnqueuedAsync(root.Id, token, actionId, Now));
        await store.ReleaseDispatchAsync(root.Id, token, "wrong status", Now);

        var incompletePlan = new MuleExecutionPlan
        {
            Key = ExecutionPlanKey.From("incomplete"), Status = MuleExecutionPlanStatus.Running,
            CreatedOnUtc = Now, UpdatedOnUtc = Now
        };
        var incompleteStep = Step(incompletePlan.Id, ExecutionPlanStepKey.From("incomplete"));
        incompleteStep.Status = MuleExecutionPlanStepStatus.Dispatching;
        incompleteStep.DispatchToken = null;
        incompleteStep.LockedUntilUtc = null;
        await store.AddAsync(incompletePlan, [incompleteStep]);
        Assert.Empty(await store.ClaimReadyStepsAsync(
            incompletePlan.Id, token, 1, Now.AddMinutes(1), Now));
        Assert.Null(await store.MarkEnqueuedAsync(incompleteStep.Id, token, Ulid.NewUlid(), Now));
        await store.ReleaseDispatchAsync(incompleteStep.Id, token, "missing token", Now);
    }

    [Fact]
    public async Task Signal_Should_Pulse_Timeout_And_Observe_Cancellation()
    {
        var signal = new MuleExecutionPlanSignal();
        signal.Pulse(Ulid.Empty);
        Assert.Null(await signal.WaitAsync(TimeSpan.FromMilliseconds(10), default));
        var id = Ulid.NewUlid();
        signal.Pulse(id);
        Assert.Equal(id, await signal.WaitAsync(TimeSpan.Zero, default));
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await signal.WaitAsync(TimeSpan.FromSeconds(1), cancelled.Token));
    }

    [Fact]
    public async Task Hosted_Runtime_Should_Execute_Dependent_Actions_End_To_End()
    {
        var recorder = new ExecutionRecorder();
        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton(recorder);
                services.AddMule(mule => mule
                    .UseInMemory()
                    .UseExecutionPlans(options =>
                    {
                        options.RecoveryInterval = TimeSpan.FromMilliseconds(20);
                        options.DispatchLockDuration = TimeSpan.FromSeconds(1);
                    })
                    .For<ExecutionRecorder, Request>(Action,
                        (service, context, _) => service.RecordAsync(context.Payload)));
            })
            .Build();
        await host.StartAsync();
        Ulid planId;
        using (var scope = host.Services.CreateScope())
        {
            planId = await scope.ServiceProvider.GetRequiredService<IMuleExecutionPlanClient>().StartAsync(
                PlanKey,
                plan => plan
                    .Step(Reserve, Action, new Request("reserve"), options => options.Lane = "orders")
                    .Step(Capture, Action, new Request("capture"), Reserve),
                options =>
                {
                    options.CorrelationId = "order-42";
                    options.Tenant = TenantKey.From("north");
                    options.Resource = ResourceKey.From("order-42");
                });
        }

        await WaitAsync(async () =>
        {
            using var scope = host.Services.CreateScope();
            return (await scope.ServiceProvider.GetRequiredService<IMuleExecutionPlanClient>().GetAsync(planId))
                ?.Plan.Status == MuleExecutionPlanStatus.Completed;
        });
        Assert.Equal(["reserve", "capture"], recorder.Values);
        using (var scope = host.Services.CreateScope())
        {
            var snapshot = await scope.ServiceProvider.GetRequiredService<IMuleExecutionPlanClient>().GetAsync(planId);
            Assert.All(snapshot.Steps, step => Assert.Equal(MuleExecutionPlanStepStatus.Completed, step.Status));
            Assert.All(snapshot.Steps, step => Assert.NotNull(step.ActionId));
        }
        await host.StopAsync();
    }

    [Fact]
    public void Registration_And_Constructors_Should_Validate_Dependencies()
    {
        Assert.Throws<ArgumentNullException>(() => MuleExecutionPlanRegistrationExtensions.UseExecutionPlans(null));
        var store = Substitute.For<IMuleExecutionPlanStore>();
        var client = Substitute.For<IMuleClient>();
        var actions = Substitute.For<IMuleExecutionStorage>();
        var payloads = Substitute.For<IMulePayloadPipeline>();
        var lifecycle = Substitute.For<IMuleLifecycleObserver>();
        var signal = new MuleExecutionPlanSignal();
        var options = Options.Create(new MuleExecutionPlansOptions());
        var time = new FixedTimeProvider();
        Assert.Throws<ArgumentNullException>(() => new MuleExecutionPlanEngine(null, client, actions, payloads, lifecycle, signal, options, time));
        Assert.Throws<ArgumentNullException>(() => new MuleExecutionPlanEngine(store, null, actions, payloads, lifecycle, signal, options, time));
        Assert.Throws<ArgumentNullException>(() => new MuleExecutionPlanEngine(store, client, null, payloads, lifecycle, signal, options, time));
        Assert.Throws<ArgumentNullException>(() => new MuleExecutionPlanEngine(store, client, actions, null, lifecycle, signal, options, time));
        Assert.Throws<ArgumentNullException>(() => new MuleExecutionPlanEngine(store, client, actions, payloads, null, signal, options, time));
        Assert.Throws<ArgumentNullException>(() => new MuleExecutionPlanEngine(store, client, actions, payloads, lifecycle, null, options, time));
        Assert.Throws<ArgumentNullException>(() => new MuleExecutionPlanEngine(store, client, actions, payloads, lifecycle, signal, null, time));
        Assert.Throws<ArgumentNullException>(() => new MuleExecutionPlanEngine(store, client, actions, payloads, lifecycle, signal, options, null));
        Assert.Throws<ArgumentNullException>(() => new MuleExecutionPlanLifecycleSubscriber(null));
        Assert.Throws<ArgumentNullException>(() => new MuleExecutionPlanHostedService(null, signal, options));
        Assert.Throws<ArgumentNullException>(() => new MuleExecutionPlanHostedService(Substitute.For<IServiceScopeFactory>(), null, options));
        Assert.Throws<ArgumentNullException>(() => new MuleExecutionPlanHostedService(Substitute.For<IServiceScopeFactory>(), signal, null));
    }

    [Fact]
    public void Registration_Should_Reject_A_Storage_Without_Execution_Capability()
    {
        var services = new ServiceCollection();
        services.AddMule(mule => mule.UseExecutionPlans());
        services.AddScoped(_ => Substitute.For<IMuleStorage>());
        using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();

        var exception = Assert.Throws<InvalidOperationException>(() =>
            scope.ServiceProvider.GetRequiredService<IMuleExecutionStorage>());
        Assert.Contains(nameof(IMuleExecutionStorage), exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Hosted_Service_Should_Normalize_And_Recover_Active_Plans()
    {
        var normalize = typeof(MuleExecutionPlanHostedService).GetMethod(
            "Normalize", BindingFlags.Static | BindingFlags.NonPublic)!;
        Assert.Equal(TimeSpan.FromSeconds(30), normalize.Invoke(null, [TimeSpan.Zero]));
        Assert.Equal(TimeSpan.FromSeconds(2), normalize.Invoke(null, [TimeSpan.FromSeconds(2)]));

        var planId = Ulid.NewUlid();
        var store = Substitute.For<IMuleExecutionPlanStore>();
        store.GetActivePlanIdsAsync(Arg.Any<CancellationToken>()).Returns(new[] { planId });
        store.GetAsync(planId, Arg.Any<CancellationToken>()).Returns(new MuleExecutionPlanSnapshot
        {
            Plan = new MuleExecutionPlan { Id = planId, Key = PlanKey, Status = MuleExecutionPlanStatus.Completed }
        });
        var services = new ServiceCollection();
        services.AddSingleton(store);
        services.AddSingleton(Substitute.For<IMuleClient>());
        services.AddSingleton(Substitute.For<IMuleExecutionStorage>());
        services.AddSingleton(Substitute.For<IMulePayloadPipeline>());
        services.AddSingleton(Substitute.For<IMuleLifecycleObserver>());
        services.AddSingleton(new MuleExecutionPlanSignal());
        services.AddSingleton(Options.Create(new MuleExecutionPlansOptions()));
        services.AddSingleton<TimeProvider>(new FixedTimeProvider());
        services.AddScoped<MuleExecutionPlanEngine>();
        await using var provider = services.BuildServiceProvider();
        var hosted = new MuleExecutionPlanHostedService(
            provider.GetRequiredService<IServiceScopeFactory>(),
            new MuleExecutionPlanSignal(),
            Options.Create(new MuleExecutionPlansOptions()));
        var recover = typeof(MuleExecutionPlanHostedService).GetMethod(
            "RecoverAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

        await (ValueTask)recover.Invoke(hosted, [CancellationToken.None])!;

        await store.Received(1).GetAsync(planId, Arg.Any<CancellationToken>());
    }

    private static (MuleExecutionPlan Plan, IReadOnlyCollection<MuleExecutionPlanStep> Steps) Model(
        MuleExecutionPlanFailureMode failureMode = MuleExecutionPlanFailureMode.FailPlan,
        bool includeIndependent = false)
    {
        var plan = new MuleExecutionPlan
        {
            Key = PlanKey, Status = MuleExecutionPlanStatus.Running, FailureMode = failureMode,
            CorrelationId = "order-42", CreatedOnUtc = Now, UpdatedOnUtc = Now
        };
        List<MuleExecutionPlanStep> steps =
        [
            Step(plan.Id, Reserve),
            Step(plan.Id, Capture, Reserve)
        ];
        if (includeIndependent) steps.Add(Step(plan.Id, ExecutionPlanStepKey.From("notify")));
        return (plan, steps);
    }

    private static MuleExecutionPlanStep Step(Ulid planId, ExecutionPlanStepKey key, params ExecutionPlanStepKey[] dependencies) => new()
    {
        PlanId = planId, Key = key, ActionKey = Action,
        Dependencies = ExecutionPlanDependencies.Serialize(dependencies), Payload = "{}",
        PayloadType = typeof(Request).AssemblyQualifiedName,
        PayloadClrType = typeof(Request).AssemblyQualifiedName, Lane = "orders",
        Status = MuleExecutionPlanStepStatus.Pending, CreatedOnUtc = Now, UpdatedOnUtc = Now
    };

    private static async Task WaitAsync(Func<Task<bool>> condition)
    {
        var deadline = DateTimeOffset.UtcNow.AddSeconds(10);
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (await condition()) return;
            await Task.Delay(25);
        }
        throw new TimeoutException("Execution plan did not complete.");
    }

    private sealed record Request(string Value);

    private sealed class ExecutionRecorder
    {
        private readonly List<string> _values = [];
        public IReadOnlyList<string> Values { get { lock (_values) return _values.ToArray(); } }
        public ValueTask RecordAsync(Request request)
        {
            lock (_values) _values.Add(request.Value);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class FixedTimeProvider : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => Now;
    }
}
