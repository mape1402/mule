namespace Mule.CrowCast.Tests;

using global::CrowCast;
using global::CrowCast.Backends;
using global::CrowCast.DependencyInjection;
using global::CrowCast.Membership;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Mule.Configuration;
using Mule.Dispatching;
using NSubstitute;

public sealed class CrowCastRegistrationAndReconciliationTests
{
    [Fact]
    public void Registration_Should_Be_Chained_And_Configure_Scheduled_Recovery()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(Substitute.For<ICrowCastBackend>());
        var crowCast = services.AddCrowCast();
        services.Replace(ServiceDescriptor.Singleton(Substitute.For<ICrowCast>()));

        services.AddMule(mule => mule.UseCrowCast(crowCast, options =>
        {
            options.StorageNamespace = "orders";
            options.BatchSize = 17;
        }));

        var provider = services.BuildServiceProvider();
        var mule = provider.GetRequiredService<IOptions<MuleSettings>>().Value;
        var options = provider.GetRequiredService<IOptions<MuleCrowCastOptions>>().Value;
        Assert.Equal(MuleRecoveryMode.Scheduled, mule.RecoveryMode);
        Assert.Equal("orders", options.StorageNamespace);
        Assert.Equal(17, options.BatchSize);
        Assert.IsType<CrowCastPendingWorkPublisher>(provider.GetRequiredService<IMulePendingWorkNotifier>());
        Assert.Contains(services, descriptor =>
            descriptor.ServiceType == typeof(IHostedService) && descriptor.ImplementationFactory is not null);
        Assert.Contains(services, descriptor =>
            descriptor.ServiceType == typeof(IHostedService) &&
            descriptor.ImplementationType == typeof(CrowCastReconciliationService));

        var registry = Substitute.For<IMuleRegistrationBuilder>();
        Assert.Throws<ArgumentNullException>(() => MuleCrowCastRegistrationBuilderExtensions.UseCrowCast(null, crowCast));
        Assert.Throws<ArgumentNullException>(() => registry.UseCrowCast(null));
    }

    [Fact]
    public async Task Reconciliation_Should_Be_Optional_And_Only_Run_On_Coordinator()
    {
        var local = CrowCastNodeIdentity.New();
        var remote = CrowCastNodeIdentity.New();
        var crowCast = Substitute.For<ICrowCast>();
        crowCast.LocalNode.Returns(local);
        crowCast.Coordinator.Returns(remote);
        var activator = Substitute.For<IMulePendingWorkActivator>();

        Assert.Throws<ArgumentNullException>(() => new CrowCastReconciliationService(null, activator, Options.Create(new MuleCrowCastOptions())));
        Assert.Throws<ArgumentNullException>(() => new CrowCastReconciliationService(crowCast, null, Options.Create(new MuleCrowCastOptions())));
        Assert.Throws<ArgumentNullException>(() => new CrowCastReconciliationService(crowCast, activator, null));
        var nullOptions = Substitute.For<IOptions<MuleCrowCastOptions>>();
        nullOptions.Value.Returns((MuleCrowCastOptions)null);
        Assert.Throws<ArgumentNullException>(() => new CrowCastReconciliationService(crowCast, activator, nullOptions));

        var disabled = new CrowCastReconciliationService(
            crowCast,
            activator,
            Options.Create(new MuleCrowCastOptions()));
        await disabled.StartAsync(CancellationToken.None);
        await disabled.StopAsync(CancellationToken.None);

        var enabled = new CrowCastReconciliationService(
            crowCast,
            activator,
            Options.Create(new MuleCrowCastOptions
            {
                ReconciliationInterval = TimeSpan.FromMilliseconds(5)
            }));
        await enabled.StartAsync(CancellationToken.None);
        await Task.Delay(20);
        activator.DidNotReceive().SignalRecovery();
        crowCast.Coordinator.Returns(local);
        await WaitUntilAsync(() => activator.ReceivedCalls().Any(call =>
            call.GetMethodInfo().Name == nameof(IMulePendingWorkActivator.SignalRecovery)));
        await enabled.StopAsync(CancellationToken.None);
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline = DateTimeOffset.UtcNow.AddSeconds(5);
        while (!condition())
        {
            if (DateTimeOffset.UtcNow >= deadline)
                Assert.Fail("Condition was not met before timeout.");
            await Task.Delay(10);
        }
    }
}
