namespace Mule.CrowCast.Tests;

using global::CrowCast;
using global::CrowCast.Membership;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Mule.Dispatching;
using NSubstitute;

public sealed class CrowCastPendingWorkPublisherTests
{
    [Fact]
    public void Constructor_And_Target_Selection_Should_Validate_Inputs()
    {
        var crowCast = Substitute.For<ICrowCast>();
        var options = Options.Create(new MuleCrowCastOptions());
        var logger = NullLogger<CrowCastPendingWorkPublisher>.Instance;

        Assert.Throws<ArgumentNullException>(() => new CrowCastPendingWorkPublisher(null, options, logger));
        Assert.Throws<ArgumentNullException>(() => new CrowCastPendingWorkPublisher(crowCast, null, logger));
        var nullOptions = Substitute.For<IOptions<MuleCrowCastOptions>>();
        nullOptions.Value.Returns((MuleCrowCastOptions)null);
        Assert.Throws<ArgumentNullException>(() => new CrowCastPendingWorkPublisher(crowCast, nullOptions, logger));
        Assert.Throws<ArgumentNullException>(() => new CrowCastPendingWorkPublisher(crowCast, options, null));

        var id = Ulid.NewUlid();
        Assert.Throws<ArgumentException>(() => CrowCastPendingWorkPublisher.SelectTarget(id, null));
        Assert.Throws<ArgumentException>(() => CrowCastPendingWorkPublisher.SelectTarget(id, []));
        var first = CrowCastNodeIdentity.New();
        var second = CrowCastNodeIdentity.New();
        var selected = CrowCastPendingWorkPublisher.SelectTarget(id, [first, second]);
        Assert.Equal(selected, CrowCastPendingWorkPublisher.SelectTarget(id, [second, first]));
        Assert.Contains(selected, new[] { first, second });

        var lower = new CrowCastNodeIdentity(
            new CrowCastNodeId(Guid.Parse("00000000-0000-0000-0000-000000000001")),
            new CrowCastNodeGeneration(Guid.Parse("00000000-0000-0000-0000-000000000001")));
        var higher = new CrowCastNodeIdentity(
            new CrowCastNodeId(Guid.Parse("00000000-0000-0000-0000-000000000002")),
            new CrowCastNodeGeneration(Guid.Parse("00000000-0000-0000-0000-000000000002")));
        Assert.True(CrowCastPendingWorkPublisher.IsPreferredCandidate(lower, 1, null, 0));
        Assert.True(CrowCastPendingWorkPublisher.IsPreferredCandidate(higher, 2, lower, 1));
        Assert.False(CrowCastPendingWorkPublisher.IsPreferredCandidate(lower, 1, higher, 2));
        Assert.True(CrowCastPendingWorkPublisher.IsPreferredCandidate(lower, 1, higher, 1));
        Assert.False(CrowCastPendingWorkPublisher.IsPreferredCandidate(higher, 1, lower, 1));
    }

    [Fact]
    public void TryNotify_Should_Filter_Reasons_And_Apply_Bounded_Backpressure()
    {
        var publisher = CreatePublisher(
            Substitute.For<ICrowCast>(),
            new MuleCrowCastOptions
            {
                BufferCapacity = 1,
                NotifyOnQueueOverflow = false,
                NotifyOnRetry = false,
                NotifyOnDeferral = false
            });

        Assert.Throws<ArgumentNullException>(() => publisher.TryNotify(null));
        Assert.False(publisher.TryNotify(Work(MulePendingWorkReason.QueueOverflow)));
        Assert.False(publisher.TryNotify(Work(MulePendingWorkReason.Retry)));
        Assert.False(publisher.TryNotify(Work(MulePendingWorkReason.Deferred)));
        Assert.True(publisher.TryNotify(Work(MulePendingWorkReason.ReplicaRecovery)));
        Assert.False(publisher.TryNotify(Work(MulePendingWorkReason.ReplicaRecovery)));
    }

    [Fact]
    public async Task Publish_Should_Ignore_Local_And_Unavailable_Members_Then_Group_By_Target()
    {
        var local = CrowCastNodeIdentity.New();
        var remoteOne = CrowCastNodeIdentity.New();
        var remoteTwo = CrowCastNodeIdentity.New();
        var suspect = CrowCastNodeIdentity.New();
        var crowCast = Substitute.For<ICrowCast>();
        crowCast.LocalNode.Returns(local);
        crowCast.Members.Returns(new[]
        {
            Member(local, CrowCastMemberStatus.Alive),
            Member(remoteOne, CrowCastMemberStatus.Alive),
            Member(remoteTwo, CrowCastMemberStatus.Alive),
            Member(suspect, CrowCastMemberStatus.Suspect),
            Member(remoteOne, CrowCastMemberStatus.Alive)
        });
        var publisher = CreatePublisher(crowCast, new MuleCrowCastOptions { StorageNamespace = "orders" });
        var work = Enumerable.Range(0, 20)
            .Select(_ => Work(MulePendingWorkReason.QueueOverflow))
            .ToArray();

        await publisher.PublishAsync(work, CancellationToken.None);

        var calls = crowCast.ReceivedCalls()
            .Where(call => call.GetMethodInfo().Name == nameof(ICrowCast.PublishToMemberAsync))
            .ToArray();
        Assert.NotEmpty(calls);
        Assert.All(calls, call =>
        {
            var message = Assert.IsType<MulePendingWorkBatchV1>(call.GetArguments()[0]);
            var target = Assert.IsType<CrowCastNodeIdentity>(call.GetArguments()[1]);
            Assert.Equal("orders", message.StorageNamespace);
            Assert.NotEmpty(message.Items);
            Assert.Contains(target, new[] { remoteOne, remoteTwo });
        });
        Assert.Equal(work.Length, calls.Sum(call =>
            Assert.IsType<MulePendingWorkBatchV1>(call.GetArguments()[0]).Items.Count));
    }

    [Fact]
    public async Task Publish_Should_Handle_No_Remotes_Failures_And_Cancellation()
    {
        var local = CrowCastNodeIdentity.New();
        var remote = CrowCastNodeIdentity.New();
        var crowCast = Substitute.For<ICrowCast>();
        crowCast.LocalNode.Returns(local);
        crowCast.Members.Returns([Member(local, CrowCastMemberStatus.Alive)]);
        var publisher = CreatePublisher(crowCast, new MuleCrowCastOptions());

        await publisher.PublishAsync([Work(MulePendingWorkReason.Retry)], CancellationToken.None);
        await crowCast.DidNotReceiveWithAnyArgs()
            .PublishToMemberAsync(default(MulePendingWorkBatchV1), default, default);

        crowCast.Members.Returns([Member(local, CrowCastMemberStatus.Alive), Member(remote, CrowCastMemberStatus.Alive)]);
        crowCast.PublishToMemberAsync(
                Arg.Any<MulePendingWorkBatchV1>(),
                remote,
                Arg.Any<CancellationToken>())
            .Returns<ValueTask>(_ => throw new InvalidOperationException("transport failed"));
        await publisher.PublishAsync([Work(MulePendingWorkReason.Retry)], CancellationToken.None);

        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        crowCast.PublishToMemberAsync(
                Arg.Any<MulePendingWorkBatchV1>(),
                remote,
                cancellation.Token)
            .Returns<ValueTask>(_ => throw new OperationCanceledException(cancellation.Token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            publisher.PublishAsync([Work(MulePendingWorkReason.Retry)], cancellation.Token));
    }

    [Fact]
    public async Task Background_Publisher_Should_Batch_Buffered_Work()
    {
        var local = CrowCastNodeIdentity.New();
        var remote = CrowCastNodeIdentity.New();
        var crowCast = Substitute.For<ICrowCast>();
        crowCast.LocalNode.Returns(local);
        crowCast.Members.Returns([Member(local, CrowCastMemberStatus.Alive), Member(remote, CrowCastMemberStatus.Alive)]);
        var publisher = CreatePublisher(crowCast, new MuleCrowCastOptions
        {
            BatchWindow = TimeSpan.FromMilliseconds(5),
            BatchSize = 2
        });

        await publisher.StartAsync(CancellationToken.None);
        Assert.True(publisher.TryNotify(Work(MulePendingWorkReason.QueueOverflow)));
        Assert.True(publisher.TryNotify(Work(MulePendingWorkReason.QueueOverflow)));
        Assert.True(publisher.TryNotify(Work(MulePendingWorkReason.QueueOverflow)));
        await WaitUntilAsync(() => crowCast.ReceivedCalls().Count(call =>
            call.GetMethodInfo().Name == nameof(ICrowCast.PublishToMemberAsync)) >= 2);
        await publisher.StopAsync(CancellationToken.None);
    }

    private static CrowCastPendingWorkPublisher CreatePublisher(ICrowCast crowCast, MuleCrowCastOptions options)
        => new(crowCast, Options.Create(options), NullLogger<CrowCastPendingWorkPublisher>.Instance);

    private static MulePendingWork Work(MulePendingWorkReason reason)
        => new(Ulid.NewUlid(), "lane", DateTimeOffset.UtcNow, reason);

    private static CrowCastMember Member(CrowCastNodeIdentity identity, CrowCastMemberStatus status)
    {
        var now = DateTimeOffset.UtcNow;
        return new CrowCastMember(identity, status, now, now);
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
