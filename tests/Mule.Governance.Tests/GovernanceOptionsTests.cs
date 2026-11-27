namespace Mule.Governance.Tests;

using Microsoft.Extensions.Options;

public sealed class GovernanceOptionsTests
{
    [Fact]
    public void Options_Should_Resolve_All_Matching_Typed_Policies()
    {
        var actionKey = ActionKey.From("billing.capture");
        var tenant = TenantKey.From("tenant:north");
        var resource = ResourceKey.From("payments.api");
        var options = new MuleGovernanceOptions()
            .ConfigureDefault(x => x.MaxConcurrency = 10)
            .ForLane("critical", x => x.MaxConcurrency = 8)
            .ForAction(actionKey, x => x.MaxConcurrency = 6)
            .ForTenant(tenant, x => x.MaxConcurrency = 4)
            .ForResource(resource, x => x.MaxConcurrency = 2);
        var action = new DurableAction
        {
            Key = actionKey,
            Lane = "critical",
            Tenant = tenant,
            Resource = resource
        };

        var resolved = options.Resolve(action);

        Assert.Equal(5, resolved.Count);
        Assert.Equal(
            ["action:billing.capture", "default", "lane:critical", "resource:payments.api", "tenant:tenant:north"],
            resolved.Select(x => x.Key));
        Assert.Same(options, options.ForLane("critical", x => x.BurstCapacity = 2));
        options.ForTenant(TenantKey.From("tenant:south"), x => x.MaxConcurrency = 3);
        options.ForResource(ResourceKey.From("ledger.api"), x => x.MaxConcurrency = 3);
        Assert.Equal(7, options.All().Count());
        Assert.Throws<ArgumentException>(() => options.ForLane(" ", _ => { }));
        Assert.Throws<ArgumentNullException>(() => options.ConfigureDefault(null));
    }

    [Fact]
    public void Options_Should_Ignore_Disabled_And_Default_The_Lane()
    {
        var options = new MuleGovernanceOptions()
            .ForLane(MuleSettings.DefaultLane, x => x.RequestsPerSecond = 1);

        var resolved = options.Resolve(new DurableAction { Lane = null });

        Assert.Single(resolved);
        Assert.Equal("lane:default", resolved.Single().Key);
    }

    [Theory]
    [MemberData(nameof(InvalidPolicies))]
    public void Validator_Should_Reject_Invalid_Policies(Action<MuleGovernancePolicy> configure, string expected)
    {
        var options = new MuleGovernanceOptions().ConfigureDefault(configure);
        var result = new MuleGovernanceOptionsValidator().Validate(null, options);

        Assert.True(result.Failed);
        Assert.Contains(expected, result.FailureMessage);
    }

    [Fact]
    public void Validator_Should_Accept_Valid_Options_And_Reject_Null()
    {
        var validator = new MuleGovernanceOptionsValidator();

        Assert.True(validator.Validate(null, new MuleGovernanceOptions()).Succeeded);
        Assert.True(validator.Validate(null, null).Failed);
    }

    public static IEnumerable<object[]> InvalidPolicies()
    {
        yield return [new Action<MuleGovernancePolicy>(x => x.MaxConcurrency = -1), "MaxConcurrency"];
        yield return [new Action<MuleGovernancePolicy>(x => x.MinimumConcurrency = 0), "MinimumConcurrency"];
        yield return [new Action<MuleGovernancePolicy>(x => x.InitialConcurrency = 0), "InitialConcurrency"];
        yield return [new Action<MuleGovernancePolicy>(x => x.MaximumConcurrency = 0), "MaximumConcurrency"];
        yield return [new Action<MuleGovernancePolicy>(x => x.IncreaseEverySuccesses = 0), "IncreaseEverySuccesses"];
        yield return [new Action<MuleGovernancePolicy>(x => x.RequestsPerSecond = -1), "RequestsPerSecond"];
        yield return [new Action<MuleGovernancePolicy>(x => x.BurstCapacity = 0), "BurstCapacity"];
        yield return [new Action<MuleGovernancePolicy>(x => x.CircuitFailureThreshold = -1), "CircuitFailureThreshold"];
        yield return [new Action<MuleGovernancePolicy>(x => x.CircuitBreakDuration = TimeSpan.Zero), "CircuitBreakDuration"];
        yield return [new Action<MuleGovernancePolicy>(x => x.CapacityRetryDelay = TimeSpan.Zero), "CapacityRetryDelay"];
    }
}
