namespace Mule.CrowCast.Tests;

using global::CrowCast;
using global::CrowCast.Events;
using global::CrowCast.Membership;
using global::CrowCast.Messaging;
using Microsoft.Extensions.Options;
using Mule.Dispatching;
using NSubstitute;

public sealed class CrowCastPendingWorkHandlerTests
{
    [Fact]
    public async Task Handler_Should_Validate_Scope_Items_Lanes_Reasons_And_Cancellation()
    {
        var activator = Substitute.For<IMulePendingWorkActivator>();
        var crowCast = Substitute.For<ICrowCast>();
        var handler = new CrowCastPendingWorkHandler(
            activator,
            Options.Create(new MuleCrowCastOptions { StorageNamespace = "orders" }));

        Assert.Throws<ArgumentNullException>(() => new CrowCastPendingWorkHandler(null, Options.Create(new MuleCrowCastOptions())));
        Assert.Throws<ArgumentNullException>(() => new CrowCastPendingWorkHandler(activator, null));
        var nullOptions = Substitute.For<IOptions<MuleCrowCastOptions>>();
        nullOptions.Value.Returns((MuleCrowCastOptions)null);
        Assert.Throws<ArgumentNullException>(() => new CrowCastPendingWorkHandler(activator, nullOptions));

        await handler.HandleAsync(Context(new MulePendingWorkBatchV1("other", []), crowCast), CancellationToken.None);
        await handler.HandleAsync(Context(new MulePendingWorkBatchV1("orders", null), crowCast), CancellationToken.None);
        await handler.HandleAsync(Context(new MulePendingWorkBatchV1("orders", [
            null,
            new("invalid", "lane", DateTimeOffset.UtcNow, 0),
            new(Ulid.NewUlid().ToString(), " ", DateTimeOffset.UtcNow, 999),
            new(Ulid.NewUlid().ToString(), "critical", DateTimeOffset.UtcNow, (int)MulePendingWorkReason.Retry)
        ]), crowCast), CancellationToken.None);

        activator.Received(2).TryActivate(Arg.Any<MulePendingWork>());
        activator.Received(1).TryActivate(Arg.Is<MulePendingWork>(work =>
            work.Lane == MuleSettings.DefaultLane && work.Reason == MulePendingWorkReason.ReplicaRecovery));
        activator.Received(1).TryActivate(Arg.Is<MulePendingWork>(work =>
            work.Lane == "critical" && work.Reason == MulePendingWorkReason.Retry));

        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            handler.HandleAsync(Context(new MulePendingWorkBatchV1("orders", []), crowCast), cancellation.Token).AsTask());
    }

    [Fact]
    public async Task Recovery_Events_Should_Wake_On_Replica_Failure()
    {
        var remote = CrowCastNodeIdentity.New();
        var activator = Substitute.For<IMulePendingWorkActivator>();
        var handler = new CrowCastRecoveryEventHandler(activator);
        var now = DateTimeOffset.UtcNow;

        Assert.Throws<ArgumentNullException>(() => new CrowCastRecoveryEventHandler(null));

        await handler.HandleAsync(new CrowCastMemberChanged(null, Member(remote, CrowCastMemberStatus.Alive), now), CancellationToken.None);
        await handler.HandleAsync(new CrowCastMemberChanged(null, Member(remote, CrowCastMemberStatus.Suspect), now), CancellationToken.None);
        await handler.HandleAsync(new CrowCastMemberChanged(null, Member(remote, CrowCastMemberStatus.Dead), now), CancellationToken.None);
        await handler.HandleAsync(new CrowCastMemberChanged(null, Member(remote, CrowCastMemberStatus.Left), now), CancellationToken.None);

        activator.Received(2).SignalRecovery();

        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            handler.HandleAsync(new CrowCastMemberChanged(null, Member(remote, CrowCastMemberStatus.Dead), now), cancellation.Token).AsTask());
    }

    private static CrowCastMessageContext<MulePendingWorkBatchV1> Context(
        MulePendingWorkBatchV1 message,
        ICrowCast crowCast)
        => new(
            message,
            CrowCastMessage.Create("mule.pending-work.v1", ReadOnlyMemory<byte>.Empty),
            DateTimeOffset.UtcNow,
            crowCast);

    private static CrowCastMember Member(CrowCastNodeIdentity identity, CrowCastMemberStatus status)
    {
        var now = DateTimeOffset.UtcNow;
        return new CrowCastMember(identity, status, now, now);
    }
}
