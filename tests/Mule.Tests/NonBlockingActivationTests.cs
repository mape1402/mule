namespace Mule.Tests;

using Microsoft.Extensions.Options;
using Mule.Diagnostics;
using Mule.Dispatching;
using NSubstitute;

public sealed class NonBlockingActivationTests
{
    [Fact]
    public async Task Full_Immediate_Queue_Should_Coalesce_Activation_Without_Blocking_Producer()
    {
        var settings = Options.Create(new MuleSettings
        {
            DispatchQueueCapacity = 1,
            ImmediateDispatch = true,
            RecoveryMode = MuleRecoveryMode.Scheduled
        });
        var queue = new ChannelMuleDispatchQueue(settings);
        var signal = new MuleSchedulerSignal();
        var metrics = new MuleRuntimeMetrics();
        var pendingWork = Substitute.For<IMulePendingWorkNotifier>();
        var now = DateTimeOffset.Parse("2026-11-26T00:00:00Z");
        var notifier = new AmbientTransactionMuleCommitNotifier(
            queue,
            signal,
            settings,
            metrics: metrics,
            pendingWorkNotifier: pendingWork,
            timeProvider: new FixedTimeProvider(now));
        var first = Ulid.NewUlid();
        var omitted = Ulid.NewUlid();

        await notifier.NotifySavedAsync(first, MuleSettings.DefaultLane);
        var notification = notifier.NotifySavedAsync(omitted, MuleSettings.DefaultLane);

        Assert.True(notification.IsCompletedSuccessfully);
        await signal.WaitForRecoveryAsync(CancellationToken.None);
        Assert.Equal(first, (await queue.DequeueAsync(MuleSettings.DefaultLane)).ActionId);
        var snapshot = metrics.GetSnapshot(DateTimeOffset.UtcNow);
        Assert.Equal(1, snapshot.ActivationsOmitted);
        Assert.Equal(0, snapshot.ActivationsRecovered);
        pendingWork.Received(1).TryNotify(Arg.Is<MulePendingWork>(work =>
            work.ActionId == omitted &&
            work.Lane == MuleSettings.DefaultLane &&
            work.AvailableOnUtc == now &&
            work.Reason == MulePendingWorkReason.QueueOverflow));
    }

    [Fact]
    public async Task Pending_Work_Notification_Failure_Should_Not_Escape_Commit_Notifier()
    {
        var queue = Substitute.For<IMuleDispatchQueue>();
        queue.TryEnqueue(Arg.Any<Ulid>(), Arg.Any<string>()).Returns(false);
        var pendingWork = Substitute.For<IMulePendingWorkNotifier>();
        pendingWork.TryNotify(Arg.Any<MulePendingWork>())
            .Returns(_ => throw new InvalidOperationException("transport failed"));
        var signal = new MuleSchedulerSignal();
        var notifier = new AmbientTransactionMuleCommitNotifier(
            queue,
            signal,
            Options.Create(new MuleSettings()),
            pendingWorkNotifier: pendingWork);

        await notifier.NotifySavedAsync(Ulid.NewUlid(), MuleSettings.DefaultLane);

        await signal.WaitForRecoveryAsync(CancellationToken.None);
        pendingWork.Received(1).TryNotify(Arg.Any<MulePendingWork>());
    }

    [Fact]
    public async Task Pending_Work_Activator_Should_Queue_Immediate_And_Schedule_Future_Work()
    {
        var queue = Substitute.For<IMuleDispatchQueue>();
        var now = DateTimeOffset.Parse("2026-11-26T00:00:00Z");
        var metrics = new MuleRuntimeMetrics();

        Assert.Throws<ArgumentNullException>(() => new MulePendingWorkActivator(null, new MuleSchedulerSignal(), metrics, new FixedTimeProvider(now)));
        Assert.Throws<ArgumentNullException>(() => new MulePendingWorkActivator(queue, null, metrics, new FixedTimeProvider(now)));
        Assert.Throws<ArgumentNullException>(() => new MulePendingWorkActivator(queue, new MuleSchedulerSignal(), null, new FixedTimeProvider(now)));
        Assert.Throws<ArgumentNullException>(() => new MulePendingWorkActivator(queue, new MuleSchedulerSignal(), metrics, null));

        var futureSignal = new MuleSchedulerSignal();
        var activator = new MulePendingWorkActivator(queue, futureSignal, metrics, new FixedTimeProvider(now));
        Assert.Throws<ArgumentNullException>(() => activator.TryActivate(null));
        Assert.True(activator.TryActivate(new MulePendingWork(
            Ulid.NewUlid(),
            "future",
            now.AddMinutes(1),
            MulePendingWorkReason.Retry)));
        await futureSignal.WaitForRecoveryAsync(CancellationToken.None);
        queue.DidNotReceiveWithAnyArgs().TryEnqueue(default, default);

        var immediate = new MulePendingWork(Ulid.NewUlid(), "ready", now, MulePendingWorkReason.QueueOverflow);
        queue.TryEnqueue(immediate.ActionId, immediate.Lane).Returns(true);
        Assert.True(activator.TryActivate(immediate));

        var fullSignal = new MuleSchedulerSignal();
        var full = new MulePendingWorkActivator(queue, fullSignal, metrics, new FixedTimeProvider(now));
        var omitted = new MulePendingWork(Ulid.NewUlid(), "full", now, MulePendingWorkReason.ReplicaRecovery);
        queue.TryEnqueue(omitted.ActionId, omitted.Lane).Returns(false);
        Assert.False(full.TryActivate(omitted));
        await fullSignal.WaitForRecoveryAsync(CancellationToken.None);
        Assert.Equal(1, metrics.GetSnapshot(now).ActivationsOmitted);

        var manualSignal = new MuleSchedulerSignal();
        new MulePendingWorkActivator(queue, manualSignal, metrics, new FixedTimeProvider(now)).SignalRecovery();
        await manualSignal.WaitForRecoveryAsync(CancellationToken.None);
        Assert.False(new NoopMulePendingWorkNotifier().TryNotify(immediate));
    }

    private sealed class FixedTimeProvider(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }
}
