namespace Mule.Governance.Tests;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Mule.Execution;
using NSubstitute;

public sealed class GovernanceFilterTests
{
    private static readonly ActionKey Key = ActionKey.From("tests.governance.filter");

    [Fact]
    public async Task Filter_Should_Reject_Expired_Deadline()
    {
        var clock = new ManualTimeProvider();
        var filter = CreateFilter(clock, _ => { });
        using var services = new ServiceCollection().BuildServiceProvider();
        var action = new DurableAction { Key = Key, DeadlineOnUtc = clock.GetUtcNow() };
        var context = new MuleExecutionFilterContext(action, services);

        var error = await Assert.ThrowsAsync<MuleDeadlineExceededException>(async () =>
            await filter.ExecuteAsync(context, _ => ValueTask.CompletedTask, default));

        Assert.Equal(action.Id, error.ActionId);
        Assert.Equal(action.DeadlineOnUtc, error.DeadlineOnUtc);
    }

    [Fact]
    public async Task Filter_Should_Defer_And_Notify_When_Policy_Is_Saturated()
    {
        var clock = new ManualTimeProvider();
        var observer = Substitute.For<IMuleGovernanceObserver>();
        var options = Options.Create(new MuleGovernanceOptions()
            .ForAction(Key, policy => policy.MaxConcurrency = 1));
        var coordinator = new MuleGovernanceCoordinator(options, clock);
        var filter = new MuleGovernanceExecutionFilter(coordinator, [observer], clock);
        var action = new DurableAction { Key = Key };
        var held = coordinator.TryAcquire(action);
        using var services = new ServiceCollection().BuildServiceProvider();
        var context = new MuleExecutionFilterContext(action, services);
        var called = false;

        await filter.ExecuteAsync(context, _ => { called = true; return ValueTask.CompletedTask; }, default);

        Assert.False(called);
        Assert.True(context.IsDeferred);
        Assert.NotNull(context.DeferredUntilUtc);
        Assert.Equal("governance", context.DeferralReason?.Value);
        await observer.Received(1).OnThrottledAsync(
            action,
            MuleGovernancePolicyKey.ForAction(Key),
            "concurrency-limit",
            Arg.Any<DateTimeOffset>(),
            Arg.Any<CancellationToken>());
        held.Lease.Dispose();
    }

    [Fact]
    public async Task Filter_Should_Report_Success_And_Circuit_Opening()
    {
        var clock = new ManualTimeProvider();
        var observer = Substitute.For<IMuleGovernanceObserver>();
        var options = Options.Create(new MuleGovernanceOptions().ConfigureDefault(policy =>
        {
            policy.CircuitFailureThreshold = 1;
            policy.CircuitBreakDuration = TimeSpan.FromSeconds(5);
        }));
        var coordinator = new MuleGovernanceCoordinator(options, clock);
        var filter = new MuleGovernanceExecutionFilter(coordinator, [observer], clock);
        var action = new DurableAction { Key = Key };
        using var services = new ServiceCollection().BuildServiceProvider();

        await filter.ExecuteAsync(
            new MuleExecutionFilterContext(action, services),
            _ => ValueTask.CompletedTask,
            default);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await filter.ExecuteAsync(
            new MuleExecutionFilterContext(action, services),
            _ => ValueTask.FromException(new InvalidOperationException("failed")),
            default));

        await observer.Received(1).OnCircuitOpenedAsync(
            action,
            MuleGovernancePolicyKey.Default,
            clock.GetUtcNow().AddSeconds(5),
            Arg.Any<CancellationToken>());
        Assert.Equal(0, coordinator.GetSnapshot().Policies.Single().Active);
    }

    [Fact]
    public async Task Filter_Should_Validate_Constructor_And_Arguments()
    {
        var clock = new ManualTimeProvider();
        var options = Options.Create(new MuleGovernanceOptions());
        var coordinator = new MuleGovernanceCoordinator(options, clock);
        var filter = new MuleGovernanceExecutionFilter(coordinator, null, clock);
        using var services = new ServiceCollection().BuildServiceProvider();
        var context = new MuleExecutionFilterContext(new DurableAction(), services);

        Assert.Throws<ArgumentNullException>(() => new MuleGovernanceExecutionFilter(null, [], clock));
        Assert.Throws<ArgumentNullException>(() => new MuleGovernanceExecutionFilter(coordinator, [], null));
        Assert.Throws<ArgumentNullException>(() => new MuleExecutionFilterContext(null, services));
        Assert.Throws<ArgumentNullException>(() => new MuleExecutionFilterContext(new DurableAction(), null));
        Assert.Throws<ArgumentException>(() => context.DeferUntil(default, DeferralReason.From("invalid")));
        Assert.Throws<ArgumentException>(() => context.DeferUntil(clock.GetUtcNow(), default));
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await filter.ExecuteAsync(null, _ => ValueTask.CompletedTask, default));
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await filter.ExecuteAsync(context, null, default));
    }

    [Fact]
    public void Exceptions_Should_Preserve_Context()
    {
        var inner = new InvalidOperationException("inner");
        var nonRetryable = new MuleNonRetryableException("message", inner);
        var plain = new MuleNonRetryableException("plain");

        Assert.Same(inner, nonRetryable.InnerException);
        Assert.Equal("plain", plain.Message);
    }

    private static MuleGovernanceExecutionFilter CreateFilter(
        ManualTimeProvider clock,
        Action<MuleGovernanceOptions> configure)
    {
        var options = new MuleGovernanceOptions();
        configure(options);
        return new MuleGovernanceExecutionFilter(
            new MuleGovernanceCoordinator(Options.Create(options), clock),
            [],
            clock);
    }
}
