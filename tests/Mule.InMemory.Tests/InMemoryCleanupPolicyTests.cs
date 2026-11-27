namespace Mule.InMemory.Tests;

public sealed class InMemoryCleanupPolicyTests
{
    private static readonly ActionKey Key = ActionKey.From("tests.cleanup.inmemory");

    [Fact]
    public void Cleanup_Should_Filter_By_Lane_Status_And_Retention()
    {
        var store = new InMemoryMuleStore();
        var now = DateTimeOffset.UtcNow;
        var completedA = Action("a", "lane-a", DurableActionStatus.Completed, now.AddDays(-2));
        var completedB = Action("b", "lane-b", DurableActionStatus.Completed, now.AddDays(-2));
        var cancelledA = Action("c", "lane-a", DurableActionStatus.Cancelled, now.AddDays(-3));
        var recentA = Action("d", "lane-a", DurableActionStatus.Completed, now.AddMinutes(-1));
        foreach (var action in new[] { completedA, completedB, cancelledA, recentA })
            Assert.True(store.Add(action));

        var partitions = store.ReadCleanupPartitions();

        Assert.Equal(3, partitions.Count);
        Assert.Equal(1, store.Clean(new MuleCleanupRequest(
            "lane-a",
            DurableActionStatus.Completed,
            now.AddDays(-1),
            10)));
        Assert.Contains(store.Actions, x => x.Id == completedB.Id);
        Assert.Contains(store.Actions, x => x.Id == cancelledA.Id);
        Assert.Contains(store.Actions, x => x.Id == recentA.Id);
        Assert.Throws<ArgumentNullException>(() => store.Clean(null));
    }

    [Fact]
    public void Failed_Source_Should_Be_Protected_While_Replay_Is_Active()
    {
        var store = new InMemoryMuleStore();
        var now = DateTimeOffset.UtcNow;
        var failed = Action("failed", "lane-a", DurableActionStatus.Failed, now.AddDays(-10));
        Assert.True(store.Add(failed));
        var scheduled = store.ScheduleReplay(failed.Id, new MuleReplayRequest
        {
            RequestId = Ulid.NewUlid(),
            RequestedBy = "cleanup-test"
        }, now);

        var request = new MuleCleanupRequest(
            "lane-a",
            DurableActionStatus.Failed,
            now.AddDays(-1),
            10);
        Assert.Equal(0, store.Clean(request));

        var cancelled = store.Cancel(scheduled.Replay.ReplayActionId, now.AddMinutes(1));
        Assert.Equal(MuleCancellationOutcome.Cancelled, cancelled.Outcome);
        Assert.Equal(1, store.Clean(request));
    }

    [Fact]
    public async Task Storage_Should_Expose_Advanced_Cleanup_Capability()
    {
        var store = new InMemoryMuleStore();
        var storage = new InMemoryMuleStorage(store, new Mule.Diagnostics.MuleRuntimeMetrics());
        var now = DateTimeOffset.UtcNow;
        Assert.True(store.Add(Action("completed", "lane-a", DurableActionStatus.Completed, now.AddDays(-2))));

        var partitions = await storage.ReadCleanupPartitionsAsync();

        Assert.Single(partitions);
        Assert.Equal(1, await storage.CleanAsync(new MuleCleanupRequest(
            "lane-a",
            DurableActionStatus.Completed,
            now.AddDays(-1),
            10)));
        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            storage.ReadCleanupPartitionsAsync(new CancellationToken(true)));
        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            storage.CleanAsync(new MuleCleanupRequest("lane-a", DurableActionStatus.Completed, now, 1), new CancellationToken(true)));
    }

    [Fact]
    public void Cleanup_Should_Use_Legacy_Timestamps_And_Ignore_Nonterminal_Actions()
    {
        var store = new InMemoryMuleStore();
        var now = DateTimeOffset.UtcNow;
        var completed = Action("legacy-completed", "lane-a", DurableActionStatus.Completed, now.AddDays(-2));
        completed.TerminalOnUtc = null;
        var cancelled = Action("legacy-cancelled", "lane-a", DurableActionStatus.Cancelled, now.AddDays(-2));
        cancelled.TerminalOnUtc = null;
        var failedWithoutDate = Action("legacy-failed", "lane-a", DurableActionStatus.Failed, now.AddDays(-2));
        failedWithoutDate.TerminalOnUtc = null;
        var pending = Action("pending", "lane-a", DurableActionStatus.Pending, now.AddDays(-2));
        pending.TerminalOnUtc = null;
        foreach (var action in new[] { completed, cancelled, failedWithoutDate, pending })
            Assert.True(store.Add(action));

        var partitions = store.ReadCleanupPartitions();

        Assert.Equal(2, partitions.Count);
        Assert.Equal(1, store.Clean(new MuleCleanupRequest("lane-a", DurableActionStatus.Completed, now, 10)));
        Assert.Equal(1, store.Clean(new MuleCleanupRequest("lane-a", DurableActionStatus.Cancelled, now, 10)));
        Assert.Equal(0, store.Clean(new MuleCleanupRequest("lane-a", DurableActionStatus.Pending, now, 10)));
    }

    private static DurableAction Action(
        string payload,
        string lane,
        DurableActionStatus status,
        DateTimeOffset terminalOnUtc)
        => new()
        {
            Key = Key,
            Lane = lane,
            Payload = payload,
            PayloadType = typeof(string).AssemblyQualifiedName,
            Status = status,
            CreatedOnUtc = terminalOnUtc.AddMinutes(-1),
            CompletedOnUtc = status == DurableActionStatus.Completed ? terminalOnUtc : null,
            CancelledOnUtc = status == DurableActionStatus.Cancelled ? terminalOnUtc : null,
            TerminalOnUtc = terminalOnUtc
        };
}
