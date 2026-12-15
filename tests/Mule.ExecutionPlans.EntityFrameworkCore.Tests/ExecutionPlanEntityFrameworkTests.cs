namespace Mule.ExecutionPlans.EntityFrameworkCore.Tests;

using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Mule.Configuration;
using Mule.ExecutionPlans.EntityFrameworkCore.Internal;

public sealed class ExecutionPlanEntityFrameworkTests : IAsyncLifetime
{
    private static readonly DateTimeOffset Now = new(2026, 11, 27, 20, 0, 0, TimeSpan.Zero);
    private static readonly ExecutionPlanKey PlanKey = ExecutionPlanKey.From("orders.v1");
    private static readonly ExecutionPlanStepKey Reserve = ExecutionPlanStepKey.From("reserve");
    private static readonly ExecutionPlanStepKey Capture = ExecutionPlanStepKey.From("capture");
    private static readonly ActionKey ActionKey = ActionKey.From("orders.process.v1");
    private readonly SqliteConnection _connection = new("Data Source=MuleExecutionPlanTests;Mode=Memory;Cache=Shared");
    private ServiceProvider _provider;

    public async Task InitializeAsync()
    {
        await _connection.OpenAsync();
        var services = new ServiceCollection();
        services.AddDbContext<TestDbContext>(options => options.UseSqlite(_connection));
        services.AddMule(mule => mule
            .UseEntityFrameworkCore<TestDbContext>()
            .UseExecutionPlans()
            .UseEntityFrameworkExecutionPlans<TestDbContext>(options =>
            {
                options.ConfigurePlans = entity => entity.Property(x => x.CorrelationId).HasMaxLength(120);
                options.ConfigureSteps = entity => entity.Property(x => x.PayloadType).HasMaxLength(300);
            }));
        _provider = services.BuildServiceProvider();
        await using var scope = _provider.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<TestDbContext>().Database.EnsureCreatedAsync();
    }

    public async Task DisposeAsync()
    {
        if (_provider != null) await _provider.DisposeAsync();
        await _connection.DisposeAsync();
    }

    [Fact]
    public async Task Model_Should_Compose_Defaults_And_Host_Overrides()
    {
        await using var scope = _provider.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<TestDbContext>();
        var plan = context.Model.FindEntityType(typeof(MuleExecutionPlan));
        var step = context.Model.FindEntityType(typeof(MuleExecutionPlanStep));

        Assert.Equal(120, plan.FindProperty(nameof(MuleExecutionPlan.CorrelationId)).GetMaxLength());
        Assert.Equal(300, step.FindProperty(nameof(MuleExecutionPlanStep.PayloadType)).GetMaxLength());
        Assert.Equal(512, step.FindProperty(nameof(MuleExecutionPlanStep.PayloadClrType)).GetMaxLength());
        Assert.True(plan.FindProperty(nameof(MuleExecutionPlan.ConcurrencyToken)).IsConcurrencyToken);
        Assert.True(step.FindProperty(nameof(MuleExecutionPlanStep.ConcurrencyToken)).IsConcurrencyToken);
        Assert.True(step.GetIndexes().Single(x => x.Properties.Select(p => p.Name)
            .SequenceEqual([nameof(MuleExecutionPlanStep.PlanId), nameof(MuleExecutionPlanStep.Key)])).IsUnique);
        Assert.NotNull(context.Model.FindEntityType(typeof(DurableAction)));
    }

    [Fact]
    public async Task Store_Should_Execute_Dependency_Chain_And_Release_Leases()
    {
        await using var scope = _provider.CreateAsyncScope();
        var store = scope.ServiceProvider.GetRequiredService<IMuleExecutionPlanStore>();
        var (plan, steps) = Model();
        await store.AddAsync(plan, steps);
        Assert.Equal(plan.Id, Assert.Single(await store.GetActivePlanIdsAsync()));
        Assert.Equal(2, (await store.GetAsync(plan.Id)).Steps.Count);
        Assert.Null(await store.GetAsync(Ulid.NewUlid()));

        var token = Ulid.NewUlid();
        var root = Assert.Single(await store.ClaimReadyStepsAsync(plan.Id, token, 0, Now.AddMinutes(1), Now));
        Assert.Equal(Reserve, root.Key);
        Assert.Empty(await store.ClaimReadyStepsAsync(plan.Id, Ulid.NewUlid(), 1, Now.AddMinutes(1), Now));
        Assert.Null(await store.MarkEnqueuedAsync(root.Id, Ulid.NewUlid(), Ulid.NewUlid(), Now));
        var rootAction = Ulid.NewUlid();
        Assert.NotNull(await store.MarkEnqueuedAsync(root.Id, token, rootAction, Now));
        Assert.False((await store.ApplyActionStatusAsync(Ulid.NewUlid(), MuleExecutionPlanStepStatus.Completed, null, Now)).Changed);
        Assert.True((await store.ApplyActionStatusAsync(rootAction, MuleExecutionPlanStepStatus.Completed, null, Now)).Changed);

        var childToken = Ulid.NewUlid();
        var child = Assert.Single(await store.ClaimReadyStepsAsync(plan.Id, childToken, 1, Now.AddMinutes(1), Now));
        await store.ReleaseDispatchAsync(child.Id, Ulid.NewUlid(), "ignored", Now);
        await store.ReleaseDispatchAsync(child.Id, childToken, "retry", Now);
        child = Assert.Single(await store.ClaimReadyStepsAsync(plan.Id, childToken, 1, Now.AddMinutes(1), Now));
        var childAction = Ulid.NewUlid();
        await store.MarkEnqueuedAsync(child.Id, childToken, childAction, Now);
        var completed = await store.ApplyActionStatusAsync(childAction, MuleExecutionPlanStepStatus.Completed, null, Now);

        Assert.Equal(MuleExecutionPlanStatus.Completed, completed.Plan.Status);
        Assert.Empty(await store.GetActivePlanIdsAsync());
        Assert.Empty(await store.ClaimReadyStepsAsync(plan.Id, token, 1, Now, Now));
        Assert.False((await store.ApplyActionStatusAsync(childAction, MuleExecutionPlanStepStatus.Completed, null, Now)).Changed);
    }

    [Fact]
    public async Task Store_Should_Apply_Failure_Modes_And_Cancel_Active_Actions()
    {
        await using var scope = _provider.CreateAsyncScope();
        var store = scope.ServiceProvider.GetRequiredService<IMuleExecutionPlanStore>();
        var failedModel = Model();
        await store.AddAsync(failedModel.Plan, failedModel.Steps);
        var token = Ulid.NewUlid();
        var root = Assert.Single(await store.ClaimReadyStepsAsync(
            failedModel.Plan.Id, token, 1, Now.AddMinutes(1), Now));
        var failedAction = Ulid.NewUlid();
        await store.MarkEnqueuedAsync(root.Id, token, failedAction, Now);
        var failed = await store.ApplyActionStatusAsync(
            failedAction, MuleExecutionPlanStepStatus.Failed, "boom", Now);
        Assert.Equal(MuleExecutionPlanStatus.Failed, failed.Plan.Status);
        Assert.Equal(MuleExecutionPlanStepStatus.Skipped,
            (await store.GetAsync(failedModel.Plan.Id)).Steps.Single(x => x.Key == Capture).Status);

        var continuation = Model(MuleExecutionPlanFailureMode.ContinueIndependentBranches, true);
        await store.AddAsync(continuation.Plan, continuation.Steps);
        var claimed = await store.ClaimReadyStepsAsync(
            continuation.Plan.Id, token, 10, Now.AddMinutes(1), Now);
        var reserve = claimed.Single(x => x.Key == Reserve);
        var notify = claimed.Single(x => x.Key.Value == "notify");
        var reserveAction = Ulid.NewUlid();
        var notifyAction = Ulid.NewUlid();
        await store.MarkEnqueuedAsync(reserve.Id, token, reserveAction, Now);
        await store.MarkEnqueuedAsync(notify.Id, token, notifyAction, Now);
        Assert.Equal(MuleExecutionPlanStatus.Running,
            (await store.ApplyActionStatusAsync(reserveAction, MuleExecutionPlanStepStatus.Cancelled, "cancelled", Now)).Plan.Status);
        Assert.Equal(MuleExecutionPlanStatus.Failed,
            (await store.ApplyActionStatusAsync(notifyAction, MuleExecutionPlanStepStatus.Completed, null, Now)).Plan.Status);

        var cancelledModel = Model();
        await store.AddAsync(cancelledModel.Plan, cancelledModel.Steps);
        var active = Assert.Single(await store.ClaimReadyStepsAsync(
            cancelledModel.Plan.Id, token, 1, Now.AddMinutes(1), Now));
        var activeAction = Ulid.NewUlid();
        await store.MarkEnqueuedAsync(active.Id, token, activeAction, Now);
        Assert.Equal(activeAction, Assert.Single(await store.CancelAsync(cancelledModel.Plan.Id, "operator", Now)));
        Assert.Empty(await store.CancelAsync(cancelledModel.Plan.Id, "again", Now));
        Assert.Empty(await store.CancelAsync(Ulid.NewUlid(), "missing", Now));
    }

    [Fact]
    public async Task Store_Should_Preserve_Failed_Step_Error_When_Independent_Branches_Finish()
    {
        await using var scope = _provider.CreateAsyncScope();
        var store = scope.ServiceProvider.GetRequiredService<IMuleExecutionPlanStore>();
        var model = Model(MuleExecutionPlanFailureMode.ContinueIndependentBranches, true);
        await store.AddAsync(model.Plan, model.Steps);
        var token = Ulid.NewUlid();
        var ready = await store.ClaimReadyStepsAsync(model.Plan.Id, token, 10, Now.AddMinutes(1), Now);
        var failedAction = Ulid.NewUlid();
        var independentAction = Ulid.NewUlid();
        await store.MarkEnqueuedAsync(ready.Single(x => x.Key == Reserve).Id, token, failedAction, Now);
        await store.MarkEnqueuedAsync(ready.Single(x => x.Key.Value == "notify").Id, token, independentAction, Now);
        await store.ApplyActionStatusAsync(failedAction, MuleExecutionPlanStepStatus.Failed, "boom", Now);

        var transition = await store.ApplyActionStatusAsync(
            independentAction, MuleExecutionPlanStepStatus.Completed, null, Now);

        Assert.Equal(MuleExecutionPlanStatus.Failed, transition.Plan.Status);
        Assert.Equal("boom", transition.Plan.Error);
    }

    [Fact]
    public async Task Store_Should_Recover_Expired_Claim_And_Reject_Stale_Replica()
    {
        var plan = Model();
        await using var scope1 = _provider.CreateAsyncScope();
        var store1 = scope1.ServiceProvider.GetRequiredService<IMuleExecutionPlanStore>();
        await store1.AddAsync(plan.Plan, plan.Steps);
        var firstToken = Ulid.NewUlid();
        var root = Assert.Single(await store1.ClaimReadyStepsAsync(
            plan.Plan.Id, firstToken, 1, Now.AddSeconds(-1), Now));

        await using var scope2 = _provider.CreateAsyncScope();
        var store2 = scope2.ServiceProvider.GetRequiredService<IMuleExecutionPlanStore>();
        var secondToken = Ulid.NewUlid();
        var reclaimed = Assert.Single(await store2.ClaimReadyStepsAsync(
            plan.Plan.Id, secondToken, 1, Now.AddMinutes(1), Now));
        Assert.Equal(root.Id, reclaimed.Id);

        Assert.Null(await store1.MarkEnqueuedAsync(root.Id, firstToken, Ulid.NewUlid(), Now));
        await store1.ReleaseDispatchAsync(root.Id, firstToken, "stale", Now);
        Assert.NotNull(await store2.MarkEnqueuedAsync(root.Id, secondToken, Ulid.NewUlid(), Now));
    }

    [Fact]
    public async Task Store_Should_Tolerate_Incomplete_Lease_And_Lost_Terminal_Update()
    {
        await using var scope1 = _provider.CreateAsyncScope();
        var store1 = scope1.ServiceProvider.GetRequiredService<IMuleExecutionPlanStore>();
        var incomplete = Model();
        var incompleteRoot = incomplete.Steps.Single(x => x.Key == Reserve);
        incompleteRoot.Status = MuleExecutionPlanStepStatus.Dispatching;
        incompleteRoot.DispatchToken = null;
        incompleteRoot.LockedUntilUtc = null;
        await store1.AddAsync(incomplete.Plan, incomplete.Steps);
        var token = Ulid.NewUlid();
        Assert.Empty(await store1.ClaimReadyStepsAsync(
            incomplete.Plan.Id, token, 1, Now.AddMinutes(1), Now));
        Assert.Null(await store1.MarkEnqueuedAsync(incompleteRoot.Id, token, Ulid.NewUlid(), Now));
        await store1.ReleaseDispatchAsync(incompleteRoot.Id, token, "missing token", Now);

        var localMismatch = Model();
        var localRoot = localMismatch.Steps.Single(x => x.Key == Reserve);
        await store1.AddAsync(localMismatch.Plan, localMismatch.Steps);
        localRoot.Status = MuleExecutionPlanStepStatus.Dispatching;
        localRoot.LockedUntilUtc = null;
        Assert.Single(await store1.ClaimReadyStepsAsync(
            localMismatch.Plan.Id, token, 1, Now.AddMinutes(1), Now));

        var stale = Model();
        await store1.AddAsync(stale.Plan, stale.Steps);
        var claimed = Assert.Single(await store1.ClaimReadyStepsAsync(
            stale.Plan.Id, token, 1, Now.AddMinutes(1), Now));
        var actionId = Ulid.NewUlid();
        await store1.MarkEnqueuedAsync(claimed.Id, token, actionId, Now);
        await using var scope2 = _provider.CreateAsyncScope();
        var store2 = scope2.ServiceProvider.GetRequiredService<IMuleExecutionPlanStore>();
        Assert.True((await store2.ApplyActionStatusAsync(
            actionId, MuleExecutionPlanStepStatus.Completed, null, Now)).Changed);

        Assert.False((await store1.ApplyActionStatusAsync(
            actionId, MuleExecutionPlanStepStatus.Failed, "stale", Now)).Changed);
    }

    [Fact]
    public async Task Store_Should_Validate_Arguments_And_Constructor()
    {
        Assert.Throws<ArgumentNullException>(() => new EntityFrameworkMuleExecutionPlanStore<TestDbContext>(null));
        await using var scope = _provider.CreateAsyncScope();
        var store = scope.ServiceProvider.GetRequiredService<IMuleExecutionPlanStore>();
        var model = Model();
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await store.AddAsync(null, model.Steps));
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await store.AddAsync(model.Plan, null));
        await store.ReleaseDispatchAsync(Ulid.NewUlid(), Ulid.NewUlid(), "missing", Now);
        Assert.Null(await store.MarkEnqueuedAsync(Ulid.NewUlid(), Ulid.NewUlid(), Ulid.NewUlid(), Now));
    }

    private static (MuleExecutionPlan Plan, IReadOnlyCollection<MuleExecutionPlanStep> Steps) Model(
        MuleExecutionPlanFailureMode failureMode = MuleExecutionPlanFailureMode.FailPlan,
        bool independent = false)
    {
        var plan = new MuleExecutionPlan
        {
            Key = PlanKey, Status = MuleExecutionPlanStatus.Running, FailureMode = failureMode,
            CorrelationId = $"order-{Ulid.NewUlid()}", Tenant = TenantKey.From("north"),
            Resource = ResourceKey.From("order-42"), CreatedOnUtc = Now, UpdatedOnUtc = Now
        };
        List<MuleExecutionPlanStep> steps =
        [
            Step(plan.Id, Reserve),
            Step(plan.Id, Capture, Reserve)
        ];
        if (independent) steps.Add(Step(plan.Id, ExecutionPlanStepKey.From("notify")));
        return (plan, steps);
    }

    private static MuleExecutionPlanStep Step(
        Ulid planId,
        ExecutionPlanStepKey key,
        params ExecutionPlanStepKey[] dependencies) => new()
    {
        PlanId = planId, Key = key, ActionKey = ActionKey,
        Dependencies = System.Text.Json.JsonSerializer.Serialize(dependencies.Select(x => x.Value)), Payload = "{}",
        PayloadType = typeof(object).AssemblyQualifiedName!, PayloadClrType = typeof(object).AssemblyQualifiedName!,
        PayloadVersion = 1, Lane = "orders",
        Status = MuleExecutionPlanStepStatus.Pending, CreatedOnUtc = Now, UpdatedOnUtc = Now
    };

    private sealed class TestDbContext(DbContextOptions<TestDbContext> options) : DbContext(options);
}
