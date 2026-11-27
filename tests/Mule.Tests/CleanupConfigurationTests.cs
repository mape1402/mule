namespace Mule.Tests;

using Mule.Configuration;
using Mule.Dispatching;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

public sealed class CleanupConfigurationTests
{
    [Fact]
    public void Builder_Should_Configure_Global_And_Lane_Policies()
    {
        var settings = new MuleSettings();
        var builder = new MuleCleanupBuilder(settings.Cleanup);

        builder
            .Scheduled()
            .Every(TimeSpan.FromMinutes(5))
            .WithBatchSize(250)
            .WithMaxBatchesPerCycle(4)
            .YieldBetweenBatches(TimeSpan.FromMilliseconds(2))
            .Retain(DurableActionStatus.Completed, TimeSpan.FromDays(7))
            .Retain(DurableActionStatus.Failed, TimeSpan.FromDays(30))
            .KeepForever(DurableActionStatus.Cancelled)
            .ForLane(" priority ", lane => lane
                .Every(TimeSpan.FromMinutes(1))
                .WithBatchSize(50)
                .WithMaxBatchesPerCycle(2)
                .YieldBetweenBatches(TimeSpan.FromMilliseconds(1))
                .Retain(DurableActionStatus.Completed, TimeSpan.FromHours(6))
                .KeepForever(DurableActionStatus.Failed));

        settings.Cleanup.IsConfigured = true;
        var completed = MuleCleanupPolicyResolver.Resolve(
            settings,
            new MuleCleanupPartition("priority", DurableActionStatus.Completed, DateTimeOffset.UtcNow));

        Assert.Equal(MuleCleanupMode.Scheduled, MuleCleanupPolicyResolver.GetMode(settings));
        Assert.Equal(TimeSpan.FromHours(6), completed.Retention);
        Assert.Equal(TimeSpan.FromMinutes(1), completed.Interval);
        Assert.Equal(50, completed.BatchSize);
        Assert.Equal(2, completed.MaxBatchesPerCycle);
        Assert.Equal(TimeSpan.FromMilliseconds(1), completed.YieldBetweenBatches);
        Assert.Null(MuleCleanupPolicyResolver.Resolve(
            settings,
            new MuleCleanupPartition("priority", DurableActionStatus.Failed, DateTimeOffset.UtcNow)));
        Assert.Null(MuleCleanupPolicyResolver.Resolve(
            settings,
            new MuleCleanupPartition("default", DurableActionStatus.Cancelled, DateTimeOffset.UtcNow)));
    }

    [Fact]
    public void Resolver_Should_Preserve_Legacy_Completed_Cleanup()
    {
        var settings = new MuleSettings
        {
            CleanupMode = MuleCleanupMode.Polling,
            CleanupInterval = TimeSpan.FromMinutes(3),
            CompletedRetention = TimeSpan.FromDays(2),
            CleanupBatchSize = 42
        };
        var partition = new MuleCleanupPartition("default", DurableActionStatus.Completed, DateTimeOffset.UtcNow);

        var policy = MuleCleanupPolicyResolver.Resolve(settings, partition);

        Assert.Equal(MuleCleanupMode.Polling, MuleCleanupPolicyResolver.GetMode(settings));
        Assert.Equal(TimeSpan.FromDays(2), policy.Retention);
        Assert.Equal(TimeSpan.FromMinutes(3), policy.Interval);
        Assert.Equal(42, policy.BatchSize);
        Assert.Null(MuleCleanupPolicyResolver.Resolve(
            settings,
            new MuleCleanupPartition("default", DurableActionStatus.Failed, DateTimeOffset.UtcNow)));
    }

    [Fact]
    public void Resolver_Should_Normalize_Invalid_Direct_Settings_And_Use_Global_Fallbacks()
    {
        var settings = new MuleSettings
        {
            CleanupMode = MuleCleanupMode.Scheduled,
            CleanupInterval = TimeSpan.Zero,
            CompletedRetention = TimeSpan.FromSeconds(-1),
            CleanupBatchSize = 0
        };
        settings.Cleanup.IsConfigured = true;
        settings.Cleanup.Interval = TimeSpan.Zero;
        settings.Cleanup.BatchSize = 0;
        settings.Cleanup.MaxBatchesPerCycle = 0;
        settings.Cleanup.YieldBetweenBatches = TimeSpan.FromMilliseconds(-1);

        var policy = MuleCleanupPolicyResolver.Resolve(
            settings,
            new MuleCleanupPartition(null, DurableActionStatus.Completed, DateTimeOffset.UtcNow));

        Assert.Equal(MuleCleanupMode.Scheduled, MuleCleanupPolicyResolver.GetMode(settings));
        Assert.Equal(MuleSettings.DefaultLane, policy.Lane);
        Assert.Equal(TimeSpan.FromDays(1), policy.Retention);
        Assert.Equal(TimeSpan.FromMinutes(10), policy.Interval);
        Assert.Equal(1, policy.BatchSize);
        Assert.Equal(1, policy.MaxBatchesPerCycle);
        Assert.Equal(TimeSpan.Zero, policy.YieldBetweenBatches);
        Assert.Equal(TimeSpan.FromMinutes(10), MuleCleanupPolicyResolver.GetDefaultInterval(settings));
    }

    [Fact]
    public void Registration_Should_Expose_Advanced_Cleanup_Without_Breaking_Legacy_Overload()
    {
        var services = new ServiceCollection();
        services.AddMule(mule => mule.UseCleanup(cleanup => cleanup
            .Polling()
            .Retain(DurableActionStatus.Completed, TimeSpan.FromHours(12))));
        using var provider = services.BuildServiceProvider();
        var settings = provider.GetRequiredService<IOptions<MuleSettings>>().Value;

        Assert.True(settings.Cleanup.IsConfigured);
        Assert.Equal(MuleCleanupMode.Polling, settings.Cleanup.Mode);
        Assert.Equal(TimeSpan.FromHours(12), settings.Cleanup.Retentions[DurableActionStatus.Completed]);

        var builder = new MuleRegistrationBuilder(new ServiceCollection(), new MuleActionRegistry());
        Assert.Throws<ArgumentNullException>(() => builder.UseCleanup((Action<IMuleCleanupBuilder>)null));
    }

    [Fact]
    public void Builder_Should_Reject_Invalid_Policies()
    {
        var builder = new MuleCleanupBuilder(new MuleCleanupSettings());

        Assert.Throws<ArgumentOutOfRangeException>(() => builder.Retain(DurableActionStatus.Pending, TimeSpan.Zero));
        Assert.Throws<ArgumentOutOfRangeException>(() => builder.KeepForever(DurableActionStatus.Locked));
        Assert.Throws<ArgumentOutOfRangeException>(() => builder.Retain(DurableActionStatus.Completed, TimeSpan.FromSeconds(-1)));
        Assert.Throws<ArgumentOutOfRangeException>(() => builder.Every(TimeSpan.Zero));
        Assert.Throws<ArgumentOutOfRangeException>(() => builder.WithBatchSize(0));
        Assert.Throws<ArgumentOutOfRangeException>(() => builder.WithMaxBatchesPerCycle(0));
        Assert.Throws<ArgumentOutOfRangeException>(() => builder.YieldBetweenBatches(TimeSpan.FromMilliseconds(-1)));
        Assert.Throws<ArgumentException>(() => builder.ForLane(" ", _ => { }));
        Assert.Throws<ArgumentNullException>(() => builder.ForLane("lane", null));
        Assert.Throws<ArgumentNullException>(() => new MuleCleanupBuilder(null));
        Assert.Throws<ArgumentNullException>(() => new MuleLaneCleanupBuilder(null));

        builder.Disabled().Polling();

        builder.ForLane("lane", lane =>
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => lane.Every(TimeSpan.Zero));
            Assert.Throws<ArgumentOutOfRangeException>(() => lane.WithBatchSize(0));
            Assert.Throws<ArgumentOutOfRangeException>(() => lane.WithMaxBatchesPerCycle(0));
            Assert.Throws<ArgumentOutOfRangeException>(() => lane.YieldBetweenBatches(TimeSpan.FromMilliseconds(-1)));
            Assert.Throws<ArgumentOutOfRangeException>(() => lane.Retain(DurableActionStatus.Pending, TimeSpan.Zero));
            Assert.Throws<ArgumentOutOfRangeException>(() => lane.KeepForever(DurableActionStatus.Locked));
        });
    }
}
