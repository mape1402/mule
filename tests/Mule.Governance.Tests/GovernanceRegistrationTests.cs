namespace Mule.Governance.Tests;

using Microsoft.Extensions.DependencyInjection;
using Mule.Configuration;
using Mule.Execution;

public sealed class GovernanceRegistrationTests
{
    [Fact]
    public void UseGovernance_Should_Register_Optional_Runtime_Services()
    {
        var services = new ServiceCollection();
        services.AddMule(mule => mule.UseGovernance(options =>
            options.ForLane("critical", policy => policy.MaxConcurrency = 4)));

        using var provider = services.BuildServiceProvider();

        Assert.IsType<MuleGovernanceCoordinator>(provider.GetRequiredService<IMuleGovernanceDiagnostics>());
        Assert.IsType<MuleGovernanceCoordinator>(provider.GetRequiredService<IMuleGovernanceManager>());
        Assert.IsType<MuleGovernanceExecutionFilter>(provider.GetServices<IMuleExecutionFilter>().Single());
    }

    [Fact]
    public void UseGovernance_Should_Validate_Arguments()
    {
        Assert.Throws<ArgumentNullException>(() =>
            MuleGovernanceRegistrationExtensions.UseGovernance(null, _ => { }));
        var services = new ServiceCollection();
        services.AddMule(mule => Assert.Throws<ArgumentNullException>(() => mule.UseGovernance(null)));
    }
}
