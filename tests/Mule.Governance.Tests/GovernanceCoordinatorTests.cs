namespace Mule.Governance.Tests;

using Microsoft.Extensions.Options;

public sealed class GovernanceCoordinatorTests
{
    private static readonly ActionKey Key = ActionKey.From("tests.governance");

    [Fact]
    public void Coordinator_Should_Enforce_Concurrency_And_Release_Leases()
    {
        var clock = new ManualTimeProvider();
        var coordinator = Create(clock, options =>
            options.ForAction(Key, policy => policy.MaxConcurrency = 1));
        var action = new DurableAction { Key = Key };

        var first = coordinator.TryAcquire(action);
        var rejected = coordinator.TryAcquire(action);

        Assert.True(first.Accepted);
        Assert.False(rejected.Accepted);
        Assert.Equal("concurrency-limit", rejected.Reason);
        Assert.Equal("action:tests.governance", rejected.PolicyKey);
        Assert.Equal(1, coordinator.GetSnapshot().Policies.Single().Active);

        first.Lease.Dispose();
        var next = coordinator.TryAcquire(action);
        Assert.True(next.Accepted);
        next.Lease.Report(true, clock.GetUtcNow());
        Assert.Empty(next.Lease.Report(true, clock.GetUtcNow()));
        next.Lease.Dispose();
        var snapshot = coordinator.GetSnapshot();
        Assert.Equal(clock.GetUtcNow(), snapshot.CapturedOnUtc);
        var policy = snapshot.Policies.Single();
        Assert.Equal(2, policy.Admitted);
        Assert.Equal(1, policy.Throttled);
        Assert.Equal(1, policy.AvailableTokens);
        Assert.Equal(0, policy.ConsecutiveFailures);
    }

    [Fact]
    public void Coordinator_Should_Release_Earlier_Policies_When_A_Later_Policy_Rejects()
    {
        var clock = new ManualTimeProvider();
        var coordinator = Create(clock, options => options
            .ConfigureDefault(policy => policy.MaxConcurrency = 2)
            .ForLane("billing", policy => policy.MaxConcurrency = 1));
        var action = new DurableAction { Key = Key, Lane = "billing" };
        var held = coordinator.TryAcquire(action);

        var rejected = coordinator.TryAcquire(action);

        Assert.False(rejected.Accepted);
        var policies = coordinator.GetSnapshot().Policies.ToDictionary(x => x.Key.Value);
        Assert.Equal(1, policies["default"].Active);
        Assert.Equal(1, policies["lane:billing"].Active);
        held.Lease.Dispose();
    }

    [Fact]
    public void Coordinator_Should_Refill_Rate_Limit_Tokens()
    {
        var clock = new ManualTimeProvider();
        var coordinator = Create(clock, options => options.ConfigureDefault(policy =>
        {
            policy.RequestsPerSecond = 2;
            policy.BurstCapacity = 1;
        }));
        var action = new DurableAction { Key = Key };

        var first = coordinator.TryAcquire(action);
        first.Lease.Report(true, clock.GetUtcNow());
        var rejected = coordinator.TryAcquire(action);
        Assert.Equal("rate-limit", rejected.Reason);
        Assert.True(rejected.RetryOnUtc > clock.GetUtcNow());

        clock.Advance(TimeSpan.FromSeconds(1));
        var refilled = coordinator.TryAcquire(action);
        Assert.True(refilled.Accepted);
        refilled.Lease.Dispose();
    }

    [Fact]
    public void Coordinator_Should_Adapt_Concurrency_And_Open_Then_Close_Circuit()
    {
        var clock = new ManualTimeProvider();
        var coordinator = Create(clock, options => options.ConfigureDefault(policy =>
        {
            policy.AdaptiveConcurrency = true;
            policy.MinimumConcurrency = 1;
            policy.InitialConcurrency = 2;
            policy.MaximumConcurrency = 3;
            policy.IncreaseEverySuccesses = 1;
            policy.CircuitFailureThreshold = 2;
            policy.CircuitBreakDuration = TimeSpan.FromSeconds(5);
        }));
        var action = new DurableAction { Key = Key };

        coordinator.TryAcquire(action).Lease.Report(true, clock.GetUtcNow());
        Assert.Equal(3, coordinator.GetSnapshot().Policies.Single().ConcurrencyLimit);

        var firstFailure = coordinator.TryAcquire(action);
        Assert.Empty(firstFailure.Lease.Report(false, clock.GetUtcNow()));
        Assert.Equal(1, coordinator.GetSnapshot().Policies.Single().ConcurrencyLimit);
        var secondFailure = coordinator.TryAcquire(action);
        var opened = secondFailure.Lease.Report(false, clock.GetUtcNow());
        Assert.Single(opened);

        var circuitRejection = coordinator.TryAcquire(action);
        Assert.Equal("circuit-open", circuitRejection.Reason);
        Assert.Equal(1, coordinator.GetSnapshot().Policies.Single().RejectedByCircuit);

        clock.Advance(TimeSpan.FromSeconds(6));
        var recovered = coordinator.TryAcquire(action);
        Assert.True(recovered.Accepted);
        recovered.Lease.Dispose();
    }

    [Fact]
    public void Coordinator_Should_Handle_No_Policies_And_Guards()
    {
        var clock = new ManualTimeProvider();
        var coordinator = Create(clock, _ => { });
        var admission = coordinator.TryAcquire(new DurableAction { Key = Key });

        Assert.True(admission.Accepted);
        Assert.Empty(coordinator.GetSnapshot().Policies);
        admission.Lease.Dispose();
        Assert.Throws<ArgumentNullException>(() => coordinator.TryAcquire(null));
        Assert.Throws<ArgumentNullException>(() => new MuleGovernanceCoordinator(null, clock));
        Assert.Throws<ArgumentNullException>(() => new MuleGovernanceCoordinator(
            Options.Create(new MuleGovernanceOptions()), null));
    }

    [Fact]
    public async Task Manager_Should_Override_Pause_And_Reset_Configured_Policy()
    {
        var clock = new ManualTimeProvider();
        var coordinator = Create(clock, options => options.ForAction(Key, policy =>
        {
            policy.MaxConcurrency = 4;
            policy.CircuitFailureThreshold = 1;
        }));
        var key = MuleGovernancePolicyKey.ForAction(Key);
        var action = new DurableAction { Key = Key };

        await coordinator.SetConcurrencyLimitAsync(key, 1);
        var held = coordinator.TryAcquire(action);
        Assert.False(coordinator.TryAcquire(action).Accepted);
        held.Lease.Dispose();

        await coordinator.SetPausedAsync(key, true);
        Assert.Equal("paused", coordinator.TryAcquire(action).Reason);
        Assert.True(coordinator.GetSnapshot().Policies.Single().Paused);
        await coordinator.SetPausedAsync(key, false);

        var failure = coordinator.TryAcquire(action);
        failure.Lease.Report(false, clock.GetUtcNow());
        Assert.NotNull(coordinator.GetSnapshot().Policies.Single().CircuitOpenUntilUtc);
        await coordinator.ResetCircuitAsync(key);
        Assert.Null(coordinator.GetSnapshot().Policies.Single().CircuitOpenUntilUtc);

        await coordinator.SetConcurrencyLimitAsync(key, null);
        Assert.Equal(4, coordinator.GetSnapshot().Policies.Single().ConcurrencyLimit);
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
            await coordinator.SetConcurrencyLimitAsync(key, 0));
        await Assert.ThrowsAsync<KeyNotFoundException>(async () =>
            await coordinator.SetPausedAsync(MuleGovernancePolicyKey.ForLane("missing"), true));
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await coordinator.ResetCircuitAsync(default));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await coordinator.SetPausedAsync(key, false, new CancellationToken(true)));
    }

    [Fact]
    public void PolicyKey_Should_Be_Typed_And_Validate_Values()
    {
        var action = MuleGovernancePolicyKey.ForAction(Key);
        Assert.Equal("action:tests.governance", action.Value);
        Assert.Equal(action.Value, action.ToString());
        Assert.True(action == MuleGovernancePolicyKey.Parse(action.Value));
        Assert.True(action != MuleGovernancePolicyKey.Default);
        Assert.True(action.Equals((object)MuleGovernancePolicyKey.Parse(action.Value)));
        Assert.False(action.Equals(action.Value));
        Assert.Equal(default(MuleGovernancePolicyKey).GetHashCode(), default(MuleGovernancePolicyKey).GetHashCode());
        Assert.Equal("tenant:tenant:north", MuleGovernancePolicyKey.ForTenant(TenantKey.From("tenant:north")).Value);
        Assert.Equal("resource:payments", MuleGovernancePolicyKey.ForResource(ResourceKey.From("payments")).Value);
        Assert.Equal("lane:critical", MuleGovernancePolicyKey.ForLane("critical").Value);
        Assert.Throws<ArgumentException>(() => MuleGovernancePolicyKey.Parse(" "));
        Assert.Throws<ArgumentException>(() => MuleGovernancePolicyKey.ForLane(" "));
        Assert.Throws<ArgumentException>(() => MuleGovernancePolicyKey.ForAction(default));
        Assert.Throws<ArgumentException>(() => MuleGovernancePolicyKey.ForTenant(default));
        Assert.Throws<ArgumentException>(() => MuleGovernancePolicyKey.ForResource(default));
    }

    private static MuleGovernanceCoordinator Create(
        TimeProvider clock,
        Action<MuleGovernanceOptions> configure)
    {
        var options = new MuleGovernanceOptions();
        configure(options);
        return new MuleGovernanceCoordinator(Options.Create(options), clock);
    }
}

internal sealed class ManualTimeProvider : TimeProvider
{
    private DateTimeOffset _utcNow = new(2026, 11, 27, 12, 0, 0, TimeSpan.Zero);

    public override DateTimeOffset GetUtcNow() => _utcNow;

    public void Advance(TimeSpan value) => _utcNow = _utcNow.Add(value);
}
