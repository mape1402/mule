namespace Mule.Tests;

using Mule.Configuration;
using Mule.Dispatching;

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
