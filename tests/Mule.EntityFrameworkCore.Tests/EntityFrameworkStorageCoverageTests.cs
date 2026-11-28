namespace Mule.EntityFrameworkCore.Tests;

using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Mule.Diagnostics;
using Mule.EntityFrameworkCore;
using Mule.EntityFrameworkCore.Internal;
using Mule.Lifecycle;
using System.Reflection;
using Microsoft.EntityFrameworkCore.Diagnostics;

#pragma warning disable EF1001
#pragma warning disable EF1002

public sealed class EntityFrameworkStorageCoverageTests
{
    private static readonly ActionKey Key = ActionKey.From("tests.ef.coverage");

    [Fact]
    public async Task Storage_Should_Handle_Deduplication_Claims_Terminals_Cleanup_And_Diagnostics()
    {
        using var host = CreateHost(out var databasePath);
        await EnsureDatabaseAsync(host);
        var now = DateTimeOffset.UtcNow;
        var existing = CreateAction("existing", now.AddMinutes(-5), deduplicationKey: "dedupe");
        var duplicateId = CreateAction("duplicate-id", now);
        var retry = CreateAction("retry", now.AddMinutes(-3));
        var future = CreateAction("future", now.AddMinutes(-2), nextAttemptOnUtc: now.AddMinutes(5));
        var dueWithDate = CreateAction("due-with-date", now.AddMinutes(-2), nextAttemptOnUtc: now.AddSeconds(-1));
        var expired = CreateAction("expired", now.AddMinutes(-1), DurableActionStatus.Locked, lockedOnUtc: now.AddMinutes(-10));
        var active = CreateAction("active", now, DurableActionStatus.Locked, lockedOnUtc: now);
        active.Lane = " ";
        var lockedWithoutDate = CreateAction("locked-without-date", now, DurableActionStatus.Locked);
        var completed = CreateAction("completed", now.AddMinutes(-20), DurableActionStatus.Completed, completedOnUtc: now.AddMinutes(-10));
        var completedRecent = CreateAction("completed-recent", now, DurableActionStatus.Completed, completedOnUtc: now.AddMinutes(1));

        duplicateId.Id = existing.Id;

        using (var scope = host.Services.CreateScope())
        {
            var storage = (IMuleStorage)scope.ServiceProvider.GetRequiredService<IMuleStorage>();

            await storage.AddRangeAsync([]);
            await Assert.ThrowsAsync<ArgumentNullException>(() => storage.AddAsync(null));
            await Assert.ThrowsAsync<ArgumentNullException>(() => storage.AddRangeAsync(null));
            await Assert.ThrowsAsync<ArgumentException>(() => storage.AddRangeAsync([null]));

            await storage.AddRangeAsync(
            [
                existing,
                duplicateId,
                CreateAction("dedupe-again", now, deduplicationKey: "dedupe"),
                retry,
                future,
                dueWithDate,
                expired,
                active,
                lockedWithoutDate,
                completed,
                completedRecent
            ]);
            await storage.SaveChangesAsync();

            Assert.Null(await storage.FindByDeduplicationKeyAsync(Key, ""));
            Assert.Equal(existing.Id, await storage.FindByDeduplicationKeyAsync(Key, "dedupe"));
            Assert.Null(await storage.LockAsync(Ulid.NewUlid(), TimeSpan.FromMinutes(1), now));
            Assert.Null(await storage.LockAsync(active.Id, TimeSpan.FromMinutes(5), now));
            Assert.Null(await storage.LockAsync(future.Id, TimeSpan.FromMinutes(5), now));
            Assert.Null(await storage.LockAsync(completed.Id, TimeSpan.FromMinutes(5), now));

            var next = await storage.GetNextPendingOnUtcAsync(TimeSpan.FromMinutes(1), now);
            Assert.NotNull(next);

            var claimed = await storage.ClaimPendingAsync("Lane-A", 10, TimeSpan.FromMinutes(1), now);
            Assert.Contains(claimed, x => x.Id == existing.Id);
            Assert.Contains(claimed, x => x.Id == retry.Id);
            Assert.Contains(claimed, x => x.Id == expired.Id);
            Assert.Contains(claimed, x => x.Id == dueWithDate.Id);
            Assert.DoesNotContain(claimed, x => x.Id == future.Id);

            var retryClaim = claimed.Single(x => x.Id == retry.Id);
            await storage.MarkFailedAsync(retryClaim.Id, "retry later", now, now.AddSeconds(5));
            var terminalClaim = claimed.Single(x => x.Id == expired.Id);
            await storage.MarkFailedAsync(terminalClaim.Id, "terminal", now, null);
            await ((IMuleBatchTerminalStorage)storage).MarkCompletedRangeAsync([]);
            await Assert.ThrowsAsync<ArgumentNullException>(() => ((IMuleBatchTerminalStorage)storage).MarkCompletedRangeAsync(null));
            await ((IMuleBatchTerminalStorage)storage).MarkCompletedRangeAsync(
            [
                new MuleCompletedAction(existing.Id, now.AddSeconds(10))
            ]);
            await Assert.ThrowsAsync<InvalidOperationException>(() => storage.MarkCompletedAsync(Ulid.NewUlid(), now));

            Assert.Equal(completed.CompletedOnUtc, await storage.GetOldestCompletedOnUtcAsync());
            Assert.Equal(0, await storage.CleanCompletedAsync(now.AddMinutes(-30), 10));
            Assert.Equal(1, await storage.CleanCompletedAsync(now.AddMinutes(-1), 1));
            await storage.SaveChangesAsync();
        }

        using (var scope = host.Services.CreateScope())
        {
            var diagnostics = scope.ServiceProvider.GetRequiredService<IMuleDiagnostics>();
            var snapshot = await diagnostics.GetSnapshotAsync();

            Assert.True(snapshot.Completed >= 1);
            Assert.True(snapshot.Failed >= 1);
            Assert.True(snapshot.Pending >= 1);
            Assert.NotNull(snapshot.OldestPendingOnUtc);
            Assert.NotNull(snapshot.OldestFailedOnUtc);
            Assert.True(snapshot.BacklogByLane.ContainsKey("Lane-A"));
            Assert.True(snapshot.FailuresByActionKey.ContainsKey(Key));
            Assert.True(snapshot.RetriesByActionKey.ContainsKey(Key));
            Assert.NotNull(snapshot.AverageEnqueueToExecutionLatency);
            Assert.NotNull(snapshot.AverageEnqueueToTerminalLatency);
        }

        TryDelete(databasePath);
    }

    [Fact]
    public async Task SaveChanges_Should_Record_Duplicate_When_Host_Configures_Unique_Dedupe_Index()
    {
        using var host = CreateHost(
            out var databasePath,
            options => options.ConfigureActions(entity =>
            {
                entity.HasIndex(x => new { x.Key, x.DeduplicationKey }).IsUnique();
            }));
        await EnsureDatabaseAsync(host);
        var first = CreateAction("first", DateTimeOffset.UtcNow, deduplicationKey: "unique");
        var second = CreateAction("second", DateTimeOffset.UtcNow, deduplicationKey: "unique");

        using var scope = host.Services.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<TestDbContext>();
        db.Set<DurableAction>().Add(first);
        await db.SaveChangesAsync();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleStorage>();
        await storage.AddAsync(second);
        await storage.SaveChangesAsync();

        var metrics = scope.ServiceProvider.GetRequiredService<MuleRuntimeMetrics>().GetSnapshot(DateTimeOffset.UtcNow);
        Assert.Equal(1, metrics.DuplicatesIgnored);
        Assert.Equal(1, await db.Set<DurableAction>().CountAsync());

        TryDelete(databasePath);
    }

    [Fact]
    public async Task Advanced_Cleanup_Should_Filter_Partitions_And_Protect_Active_Replays()
    {
        using var host = CreateHost(out var databasePath);
        await EnsureDatabaseAsync(host);
        var now = DateTimeOffset.UtcNow;
        var completedA = CreateAction("cleanup-a", now.AddDays(-3), DurableActionStatus.Completed, completedOnUtc: now.AddDays(-2));
        var completedB = CreateAction("cleanup-b", now.AddDays(-3), DurableActionStatus.Completed, completedOnUtc: now.AddDays(-2));
        completedB.Lane = "Lane-B";
        var completedRecent = CreateAction("cleanup-recent", now.AddMinutes(-2), DurableActionStatus.Completed, completedOnUtc: now.AddMinutes(-1));
        var cancelled = CreateAction("cleanup-cancelled", now.AddDays(-4), DurableActionStatus.Cancelled);
        cancelled.CancelledOnUtc = now.AddDays(-3);
        cancelled.TerminalOnUtc = cancelled.CancelledOnUtc;
        var failed = CreateAction("cleanup-failed", now.AddDays(-4), DurableActionStatus.Failed);
        failed.TerminalOnUtc = now.AddDays(-3);

        using (var scope = host.Services.CreateScope())
        {
            var storage = scope.ServiceProvider.GetRequiredService<IMuleStorage>();
            await storage.AddRangeAsync([completedA, completedB, completedRecent, cancelled, failed]);
            await storage.SaveChangesAsync();
            var replay = await scope.ServiceProvider.GetRequiredService<IMuleReplayStorage>().ScheduleAsync(
                failed.Id,
                new MuleReplayRequest { RequestId = Ulid.NewUlid(), RequestedBy = "cleanup-test" },
                now);
            Assert.Equal(MuleReplayOutcome.Scheduled, replay.Outcome);
        }

        using (var scope = host.Services.CreateScope())
        {
            var cleanup = Assert.IsAssignableFrom<IMuleCleanupStorage>(scope.ServiceProvider.GetRequiredService<IMuleStorage>());
            var partitions = await cleanup.ReadCleanupPartitionsAsync();
            Assert.Contains(partitions, x => x.Lane == "Lane-A" && x.Status == DurableActionStatus.Completed);
            Assert.Contains(partitions, x => x.Lane == "Lane-B" && x.Status == DurableActionStatus.Completed);
            Assert.Contains(partitions, x => x.Status == DurableActionStatus.Failed);

            Assert.Equal(1, await cleanup.CleanAsync(new MuleCleanupRequest(
                "Lane-A",
                DurableActionStatus.Completed,
                now.AddDays(-1),
                10)));
            Assert.Equal(0, await cleanup.CleanAsync(new MuleCleanupRequest(
                "Lane-A",
                DurableActionStatus.Failed,
                now.AddDays(-1),
                10)));
            Assert.Equal(1, await cleanup.CleanAsync(new MuleCleanupRequest(
                "Lane-A",
                DurableActionStatus.Cancelled,
                now.AddDays(-1),
                0)));
            await Assert.ThrowsAsync<ArgumentNullException>(() => cleanup.CleanAsync(null));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => cleanup.CleanAsync(new MuleCleanupRequest(
                "Lane-A",
                DurableActionStatus.Pending,
                now,
                1)));
        }

        using (var scope = host.Services.CreateScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<TestDbContext>();
            Assert.False(await db.Set<DurableAction>().AnyAsync(x => x.Id == completedA.Id));
            Assert.True(await db.Set<DurableAction>().AnyAsync(x => x.Id == completedB.Id));
            Assert.True(await db.Set<DurableAction>().AnyAsync(x => x.Id == completedRecent.Id));
            Assert.False(await db.Set<DurableAction>().AnyAsync(x => x.Id == cancelled.Id));
            Assert.True(await db.Set<DurableAction>().AnyAsync(x => x.Id == failed.Id));
            var indexes = db.Model.FindEntityType(typeof(DurableAction)).GetIndexes();
            Assert.Contains(indexes, index => index.Properties.Select(x => x.Name).SequenceEqual(
                [nameof(DurableAction.Status), nameof(DurableAction.TerminalOnUtc), nameof(DurableAction.Id)]));
            Assert.Contains(indexes, index => index.Properties.Select(x => x.Name).SequenceEqual(
                [nameof(DurableAction.Lane), nameof(DurableAction.Status), nameof(DurableAction.TerminalOnUtc), nameof(DurableAction.Id)]));
        }

        TryDelete(databasePath);
    }

    [Fact]
    public async Task Advanced_Cleanup_Should_Use_Every_Terminal_Timestamp_And_Replay_Branch()
    {
        using var host = CreateHost(out var databasePath);
        await EnsureDatabaseAsync(host);
        var now = DateTimeOffset.UtcNow;
        var completedTimestamp = CreateAction(
            "completed-timestamp",
            now.AddDays(-4),
            DurableActionStatus.Completed,
            completedOnUtc: now.AddDays(-3));
        completedTimestamp.TerminalOnUtc = null;
        var cancelledTimestamp = CreateAction(
            "cancelled-timestamp",
            now.AddDays(-4),
            DurableActionStatus.Cancelled);
        cancelledTimestamp.TerminalOnUtc = null;
        cancelledTimestamp.CancelledOnUtc = now.AddDays(-2);
        var missingTimestamp = CreateAction(
            "missing-timestamp",
            now.AddDays(-4),
            DurableActionStatus.Failed);
        missingTimestamp.TerminalOnUtc = null;
        var failedWithoutReplay = CreateAction(
            "failed-without-replay",
            now.AddDays(-4),
            DurableActionStatus.Failed);
        failedWithoutReplay.TerminalOnUtc = now.AddDays(-2);

        using (var scope = host.Services.CreateScope())
        {
            var storage = scope.ServiceProvider.GetRequiredService<IMuleStorage>();
            await storage.AddRangeAsync(
                [completedTimestamp, cancelledTimestamp, missingTimestamp, failedWithoutReplay]);
            await storage.SaveChangesAsync();
        }

        using (var scope = host.Services.CreateScope())
        {
            var cleanup = Assert.IsAssignableFrom<IMuleCleanupStorage>(scope.ServiceProvider.GetRequiredService<IMuleStorage>());

            Assert.Equal(1, await cleanup.CleanAsync(new MuleCleanupRequest(
                "Lane-A", DurableActionStatus.Completed, now.AddDays(-1), 10)));
            Assert.Equal(1, await cleanup.CleanAsync(new MuleCleanupRequest(
                "Lane-A", DurableActionStatus.Cancelled, now.AddDays(-1), 10)));
            Assert.Equal(1, await cleanup.CleanAsync(new MuleCleanupRequest(
                "Lane-A", DurableActionStatus.Failed, now.AddDays(-1), 10)));
        }

        using (var scope = host.Services.CreateScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<TestDbContext>();
            Assert.True(await db.Set<DurableAction>().AnyAsync(x => x.Id == missingTimestamp.Id));
            Assert.False(await db.Set<DurableAction>().AnyAsync(x => x.Id == failedWithoutReplay.Id));
        }

        TryDelete(databasePath);
    }

    [Fact]
    public async Task SaveChanges_Should_Record_Duplicate_When_Host_Unique_Index_Fails()
    {
        var options = new DbContextOptionsBuilder<ThrowingDbContext>()
            .UseSqlite("Data Source=:memory:")
            .Options;
        var db = new ThrowingDbContext(options);
        db.Set<DurableAction>().Add(CreateAction("duplicate", DateTimeOffset.UtcNow));
        var metrics = new MuleRuntimeMetrics();
        var storage = new EntityFrameworkMuleStorage<ThrowingDbContext>(new FixedFactory<ThrowingDbContext>(db), metrics);

        await storage.SaveChangesAsync();

        Assert.Equal(1, metrics.GetSnapshot(DateTimeOffset.UtcNow).DuplicatesIgnored);
    }

    [Fact]
    public async Task Storage_Should_Cover_Existing_Ids_Default_Lane_And_Concurrency_Conflicts()
    {
        using var connection = new SqliteConnection("Data Source=:memory:");
        await connection.OpenAsync();
        var options = new DbContextOptionsBuilder<ConcurrencyDbContext>()
            .UseSqlite(connection)
            .Options;
        var db = new ConcurrencyDbContext(options);
        await db.Database.EnsureCreatedAsync();
        var now = DateTimeOffset.UtcNow;
        var action = CreateAction("concurrency", now.AddSeconds(-1));
        action.DeduplicationKey = null;
        action.Lane = " ";
        db.Set<DurableAction>().Add(action);
        await db.SaveChangesAsync();
        db.ChangeTracker.Clear();
        var metrics = new MuleRuntimeMetrics();
        var storage = new EntityFrameworkMuleStorage<ConcurrencyDbContext>(new FixedFactory<ConcurrencyDbContext>(db), metrics);

        await storage.AddAsync(action);
        await storage.AddRangeAsync([action]);
        Assert.Empty(await storage.ClaimPendingAsync("other", 1, TimeSpan.FromMinutes(1), now));

        db.ThrowConcurrency = true;
        Assert.Null(await storage.LockAsync(action.Id, TimeSpan.FromMinutes(1), now));
        Assert.Empty(db.ChangeTracker.Entries<DurableAction>().Where(x => x.State != EntityState.Unchanged));

        db.ThrowConcurrency = false;
        var persisted = await db.Set<DurableAction>().SingleAsync(x => x.Id == action.Id);
        persisted.Status = DurableActionStatus.Completed;
        persisted.Lane = MuleSettings.DefaultLane;
        persisted.CompletedOnUtc = now.AddDays(-2);
        persisted.TerminalOnUtc = persisted.CompletedOnUtc;
        await db.SaveChangesAsync();
        db.ChangeTracker.Clear();
        db.ThrowConcurrency = true;
        await Assert.ThrowsAsync<DbUpdateConcurrencyException>(() => storage.CleanAsync(new MuleCleanupRequest(
            MuleSettings.DefaultLane,
            DurableActionStatus.Completed,
            now.AddDays(-1),
            1)));

        await storage.DisposeAsync();
    }

    [Fact]
    public async Task Storage_Should_Reconcile_Tracked_Concurrency_Conflicts_During_Cleanup_And_Projection()
    {
        using var connection = new SqliteConnection("Data Source=:memory:");
        await connection.OpenAsync();
        var options = new DbContextOptionsBuilder<TrackedConcurrencyDbContext>()
            .UseSqlite(connection)
            .Options;
        var db = new TrackedConcurrencyDbContext(options);
        await db.Database.EnsureCreatedAsync();
        var now = DateTimeOffset.UtcNow;
        var cleanupAction = CreateAction(
            "tracked-cleanup",
            now.AddDays(-3),
            DurableActionStatus.Completed,
            completedOnUtc: now.AddDays(-2));
        db.Add(cleanupAction);
        await db.SaveChangesAsync();
        db.ChangeTracker.Clear();
        var storage = new EntityFrameworkMuleStorage<TrackedConcurrencyDbContext>(
            new FixedFactory<TrackedConcurrencyDbContext>(db),
            new MuleRuntimeMetrics());

        db.InjectConcurrencyConflict = true;
        Assert.Equal(0, await storage.CleanAsync(new MuleCleanupRequest(
            "Lane-A", DurableActionStatus.Completed, now.AddDays(-1), 10)));

        var changed = CreateAction("projection-changed", now, DurableActionStatus.Locked, lockedOnUtc: now);
        var unchanged = CreateAction("projection-unchanged", now, DurableActionStatus.Locked, lockedOnUtc: now);
        db.AddRange(changed, unchanged);
        await db.SaveChangesAsync();
        db.ChangeTracker.Clear();
        var expectedToken = changed.ConcurrencyToken;
        changed.ConcurrencyToken = Ulid.NewUlid();
        db.InjectConcurrencyConflict = true;

        var results = await storage.ProjectStateRangeAsync(
        [
            new MuleActionStateProjection(changed, expectedToken),
            new MuleActionStateProjection(unchanged, unchanged.ConcurrencyToken)
        ]);

        Assert.Equal(MuleActionTransitionOutcome.LeaseLost,
            results.Single(x => x.ActionId == changed.Id).Outcome);
        Assert.Equal(MuleActionTransitionOutcome.Applied,
            results.Single(x => x.ActionId == unchanged.Id).Outcome);
    }

    [Fact]
    public async Task Diagnostics_Should_Return_Empty_Snapshot_With_Positive_Lock_Timeout()
    {
        using var connection = new SqliteConnection("Data Source=:memory:");
        await connection.OpenAsync();
        var optionsBuilder = new DbContextOptionsBuilder<TestDbContext>()
            .UseSqlite(connection);
        optionsBuilder.UseMuleModel();
        var options = optionsBuilder.Options;
        var factory = new InlineFactory(options);
        var metrics = new MuleRuntimeMetrics();
        metrics.RecordReplayScheduled();
        metrics.RecordReplayMaterialized();
        metrics.RecordReplayAlreadyScheduled();
        metrics.RecordReplayRejected();
        metrics.RecordReplayRetried();
        metrics.RecordReplayMaterializationFailure();
        await using var diagnostics = new EntityFrameworkMuleDiagnostics<TestDbContext>(
            factory,
            Options.Create(new MuleSettings { LockTimeout = TimeSpan.FromSeconds(1) }),
            metrics);
        await using (var db = factory.CreateDbContext())
            await db.Database.EnsureCreatedAsync();

        var snapshot = await diagnostics.GetSnapshotAsync();

        Assert.Equal(0, snapshot.Pending);
        Assert.Null(snapshot.OldestPendingAge);
        Assert.Null(snapshot.OldestLockedAge);
        Assert.Null(snapshot.AverageEnqueueToExecutionLatency);
        Assert.Null(snapshot.AverageExecutionLatency);
        Assert.Null(snapshot.AverageEnqueueToTerminalLatency);
        Assert.Equal(1, snapshot.ReplayScheduled);
        Assert.Equal(1, snapshot.ReplayMaterialized);
        Assert.Equal(1, snapshot.ReplayAlreadyScheduled);
        Assert.Equal(1, snapshot.ReplayRejected);
        Assert.Equal(1, snapshot.ReplayRetried);
        Assert.Equal(1, snapshot.ReplayMaterializationFailures);

        await using var defaultDiagnostics = new EntityFrameworkMuleDiagnostics<TestDbContext>(
            factory,
            Options.Create(new MuleSettings { LockTimeout = TimeSpan.Zero }),
            new MuleRuntimeMetrics());
        Assert.Equal(0, (await defaultDiagnostics.GetSnapshotAsync()).Pending);
    }

    [Fact]
    public void Storage_Helpers_Should_Classify_Provider_And_Unique_Constraint_Failures()
    {
        Assert.True(InvokeStorageHelper("ShouldFallbackToClientFiltering", new InvalidOperationException()));
        Assert.True(InvokeStorageHelper("ShouldFallbackToClientFiltering", new NotSupportedException()));
        Assert.False(InvokeStorageHelper("ShouldFallbackToClientFiltering", new Exception()));

        Assert.True(InvokeStorageHelper("IsUniqueConstraintViolation", new DbUpdateException("x", new Exception("unique"))));
        Assert.True(InvokeStorageHelper("IsUniqueConstraintViolation", new DbUpdateException("x", new Exception("duplicate"))));
        Assert.False(InvokeStorageHelper("IsUniqueConstraintViolation", new DbUpdateException("x", new Exception("other"))));
        Assert.False(InvokeStorageHelper("IsUniqueConstraintViolation", new DbUpdateException("x")));
        Assert.Equal(MuleSettings.DefaultLane, InvokeStorageHelper<string>("NormalizeLane", " "));
        Assert.Equal("lane", InvokeStorageHelper<string>("NormalizeLane", "lane"));

        var now = DateTimeOffset.UtcNow;
        var lockTimeout = TimeSpan.FromMinutes(1);
        var expiration = now.Subtract(lockTimeout);
        Assert.Equal(now, InvokeStorageHelper<DateTimeOffset?>(
            "GetNextPendingOnUtc", DurableActionStatus.Pending, null, null, expiration, lockTimeout, now));
        Assert.Equal(now, InvokeStorageHelper<DateTimeOffset?>(
            "GetNextPendingOnUtc", DurableActionStatus.Pending, null, now.AddSeconds(-1), expiration, lockTimeout, now));
        Assert.Equal(now.AddSeconds(1), InvokeStorageHelper<DateTimeOffset?>(
            "GetNextPendingOnUtc", DurableActionStatus.Pending, null, now.AddSeconds(1), expiration, lockTimeout, now));
        Assert.Null(InvokeStorageHelper<DateTimeOffset?>(
            "GetNextPendingOnUtc", DurableActionStatus.Locked, null, null, expiration, lockTimeout, now));
        Assert.Equal(now, InvokeStorageHelper<DateTimeOffset?>(
            "GetNextPendingOnUtc", DurableActionStatus.Locked, expiration, null, expiration, lockTimeout, now));
        var activeLock = now.AddSeconds(-10);
        Assert.Equal(activeLock.Add(lockTimeout), InvokeStorageHelper<DateTimeOffset?>(
            "GetNextPendingOnUtc", DurableActionStatus.Locked, activeLock, null, expiration, lockTimeout, now));
        Assert.Null(InvokeStorageHelper<DateTimeOffset?>(
            "GetNextPendingOnUtc", DurableActionStatus.Completed, null, null, expiration, lockTimeout, now));
    }

    [Fact]
    public async Task Client_Fallback_Helper_Should_Cover_Server_Fallback_And_Propagation()
    {
        Assert.Equal(1, await EntityFrameworkMuleStorage<TestDbContext>.ExecuteWithClientFallbackAsync(
            () => Task.FromResult(1),
            () => Task.FromResult(2)));
        Assert.Equal(2, await EntityFrameworkMuleStorage<TestDbContext>.ExecuteWithClientFallbackAsync<int>(
            () => Task.FromException<int>(new InvalidOperationException("translate")),
            () => Task.FromResult(2)));
        await Assert.ThrowsAsync<IOException>(() =>
            EntityFrameworkMuleStorage<TestDbContext>.ExecuteWithClientFallbackAsync<int>(
                () => Task.FromException<int>(new IOException("provider")),
                () => Task.FromResult(2)));
    }

    [Fact]
    public async Task Diagnostics_Should_Classify_Past_Future_And_Unscheduled_Pending_Work()
    {
        using var connection = new SqliteConnection("Data Source=:memory:");
        await connection.OpenAsync();
        var builder = new DbContextOptionsBuilder<TestDbContext>().UseSqlite(connection);
        builder.UseMuleModel();
        var factory = new InlineFactory(builder.Options);
        await using (var db = factory.CreateDbContext())
        {
            await db.Database.EnsureCreatedAsync();
            var now = DateTimeOffset.UtcNow;
            db.AddRange(
                CreateAction("ready-unscheduled", now),
                CreateAction("ready-past", now, nextAttemptOnUtc: now.AddMinutes(-1)),
                CreateAction("future-diagnostic", now, nextAttemptOnUtc: now.AddMinutes(1)));
            await db.SaveChangesAsync();
        }

        await using var diagnostics = new EntityFrameworkMuleDiagnostics<TestDbContext>(
            factory,
            Options.Create(new MuleSettings()),
            new MuleRuntimeMetrics());
        var snapshot = await diagnostics.GetSnapshotAsync();
        Assert.Equal(3, snapshot.Pending);
        Assert.Equal(2, snapshot.Ready);
    }

    [Fact]
    public void ServiceRegistration_And_OptionsExtension_Should_Cover_Null_And_Resolution_Paths()
    {
        Assert.Throws<ArgumentNullException>(() => EntityFrameworkMuleServiceCollectionExtensions.UseEntityFrameworkMule(null, _ => { }));
        Assert.Throws<ArgumentNullException>(() => new ServiceCollection().UseEntityFrameworkMule(null));
        Assert.Throws<ArgumentNullException>(() => EntityFrameworkMuleServiceCollectionExtensions.UseEntityFrameworkCore<TestDbContext>(null));

        var services = new ServiceCollection();
        services.AddOptions<MuleSettings>();
        services.AddSingleton<MuleRuntimeMetrics>();
        Assert.Throws<InvalidOperationException>(() =>
            services.AddMule(mule => mule.UseEntityFrameworkCore<TestDbContext>()));

        var extension = new MuleDbContextOptionsExtension(options => options.ConfigureActions(_ => { }));
        var info = extension.Info;
        var debug = new Dictionary<string, string>();
        info.PopulateDebugInfo(debug);

        Assert.False(info.IsDatabaseProvider);
        Assert.Equal("using Mule ", info.LogFragment);
        Assert.Equal("1", debug["Mule"]);
        Assert.True(info.ShouldUseSameServiceProvider(new MuleDbContextOptionsExtension().Info));
        Assert.NotEqual(0, info.GetServiceProviderHashCode());

        var applyServices = new ServiceCollection();
        extension.ApplyServices(applyServices);
        extension.Validate(null);
        Assert.Contains(applyServices, descriptor => descriptor.ServiceType == typeof(IModelCustomizer));

        var instanceServices = new ServiceCollection();
        var instanceOptions = new DbContextOptionsBuilder<TestDbContext>()
            .UseSqlite("Data Source=:memory:")
            .Options;
        instanceServices.AddSingleton(instanceOptions);
        instanceServices.AddOptions<MuleSettings>();
        instanceServices.AddSingleton<MuleRuntimeMetrics>();
        instanceServices.AddMule(mule => mule.UseEntityFrameworkCore<TestDbContext>());
        using var provider = instanceServices.BuildServiceProvider();
        Assert.NotNull(provider.GetRequiredService<DbContextOptions<TestDbContext>>());

        var resolveOptions = typeof(EntityFrameworkMuleServiceCollectionExtensions).GetMethod(
            "ResolveOptions",
            BindingFlags.Static | BindingFlags.NonPublic).MakeGenericMethod(typeof(TestDbContext));
        var implementationTypeDescriptor = ServiceDescriptor.Transient(
            typeof(DbContextOptions<TestDbContext>),
            typeof(DbContextOptions<TestDbContext>));
        var resolvedByType = resolveOptions.Invoke(null, [implementationTypeDescriptor, provider]);
        Assert.IsType<DbContextOptions<TestDbContext>>(resolvedByType);

        var emptyDescriptor = (ServiceDescriptor)System.Runtime.CompilerServices.RuntimeHelpers
            .GetUninitializedObject(typeof(ServiceDescriptor));
        var resolutionError = Assert.Throws<TargetInvocationException>(() =>
            resolveOptions.Invoke(null, [emptyDescriptor, provider]));
        Assert.IsType<InvalidOperationException>(resolutionError.InnerException);

        var interceptorServices = new ServiceCollection();
        interceptorServices.AddDbContext<TestDbContext>(options => options.UseSqlite("Data Source=:memory:"));
        interceptorServices.AddSingleton<IMuleEntityFrameworkInterceptor, TestMuleInterceptor>();
        interceptorServices.AddMule(mule => mule.UseEntityFrameworkCore<TestDbContext>());
        using var interceptorProvider = interceptorServices.BuildServiceProvider();
        Assert.NotNull(interceptorProvider.GetRequiredService<DbContextOptions<TestDbContext>>());

        var configuredBuilder = new DbContextOptionsBuilder<TestDbContext>()
            .UseSqlite("Data Source=:memory:");
        configuredBuilder.UseMuleModel(options => options.ConfigureLifecycleJournal(entity =>
            entity.Property(x => x.ApplicationVersion).HasMaxLength(64)));
        using var configuredContext = new TestDbContext(configuredBuilder.Options);
        Assert.Equal(64, configuredContext.Model.FindEntityType(typeof(MuleLifecycleJournalEntry))
            .FindProperty(nameof(MuleLifecycleJournalEntry.ApplicationVersion))!.GetMaxLength());

        var journalEntry = new MuleLifecycleJournalEntry
        {
            EventId = Ulid.NewUlid(),
            Sequence = 42,
            ServiceId = "orders-api",
            Environment = "tests",
            InstanceId = "replica-a",
            ApplicationVersion = "4.0.0",
            Kind = MuleLifecycleEventKind.ActionCreated,
            PayloadType = typeof(string).AssemblyQualifiedName!,
            ActionId = Ulid.NewUlid(),
            ActionKey = "orders.capture.v1",
            Lane = "critical",
            CorrelationId = "correlation-42",
            OccurredOnUtc = DateTimeOffset.UtcNow,
            Payload = [1, 2, 3],
            Metadata = "{}"
        };
        Assert.Equal(42, journalEntry.Sequence);
        Assert.Equal("orders-api", journalEntry.ServiceId);
        Assert.Equal("tests", journalEntry.Environment);
        Assert.Equal("replica-a", journalEntry.InstanceId);
        Assert.Equal("4.0.0", journalEntry.ApplicationVersion);
        Assert.Equal(MuleLifecycleEventKind.ActionCreated, journalEntry.Kind);
        Assert.Contains("String", journalEntry.PayloadType);
        Assert.NotEqual(Ulid.Empty, journalEntry.EventId);
        Assert.NotEqual(Ulid.Empty, journalEntry.ActionId);
        Assert.Equal("orders.capture.v1", journalEntry.ActionKey);
        Assert.Equal("critical", journalEntry.Lane);
        Assert.Equal("correlation-42", journalEntry.CorrelationId);
        Assert.NotEqual(default, journalEntry.OccurredOnUtc);
        Assert.Equal([1, 2, 3], journalEntry.Payload);
        Assert.Equal("{}", journalEntry.Metadata);
    }

    [Fact]
    public void Constructors_Should_Validate_Dependencies()
    {
        var metrics = new MuleRuntimeMetrics();
        var optionsBuilder = new DbContextOptionsBuilder<TestDbContext>()
            .UseSqlite("Data Source=:memory:");
        optionsBuilder.UseMuleModel();
        var factory = new InlineFactory(optionsBuilder.Options);

        Assert.Throws<ArgumentNullException>(() => new EntityFrameworkMuleStorage<TestDbContext>(null, metrics));
        Assert.Throws<ArgumentNullException>(() => new EntityFrameworkMuleStorage<TestDbContext>(factory, null));
        Assert.Throws<ArgumentNullException>(() => new EntityFrameworkMuleDiagnostics<TestDbContext>(null, Options.Create(new MuleSettings()), metrics));
        Assert.Throws<ArgumentNullException>(() => new EntityFrameworkMuleDiagnostics<TestDbContext>(factory, null, metrics));
        Assert.Throws<ArgumentNullException>(() => new EntityFrameworkMuleDiagnostics<TestDbContext>(factory, Options.Create(new MuleSettings()), null));
        var muleOptionsBuilder = new DbContextOptionsBuilder<MuleDbContext>()
            .UseSqlite("Data Source=:memory:");
        muleOptionsBuilder.UseMuleModel();
        var provider = new ServiceCollection().BuildServiceProvider();
        using var storage = new EntityFrameworkMuleStorage(new MuleDbContextFactory<MuleDbContext>(provider, muleOptionsBuilder.Options), metrics);
        var diagnosticsOptionsBuilder = new DbContextOptionsBuilder<MuleDbContext>()
            .UseSqlite("Data Source=:memory:");
        diagnosticsOptionsBuilder.UseMuleModel();
        using var diagnostics = new EntityFrameworkMuleDiagnostics(
            new MuleDbContextFactory<MuleDbContext>(provider, diagnosticsOptionsBuilder.Options),
            Options.Create(new MuleSettings()),
            metrics);
        Assert.Throws<ArgumentNullException>(() => ((ModelBuilder)null).UseMuleModel());
        Assert.Throws<ArgumentNullException>(() => ((DbContextOptionsBuilder<TestDbContext>)null).UseMuleModel());
        Assert.Throws<ArgumentNullException>(() => new MuleEntityFrameworkOptions().ConfigureActions(null));
        var entityFrameworkOptions = new MuleEntityFrameworkOptions();
        Assert.Throws<ArgumentNullException>(() => entityFrameworkOptions.ConfigureLifecycleJournal(null));
        Assert.Same(entityFrameworkOptions, entityFrameworkOptions.ConfigureLifecycleJournal(_ => { }));
        Assert.Throws<ArgumentNullException>(() => new MuleDbContextFactory<TestDbContext>(null, optionsBuilder.Options));
        Assert.Throws<ArgumentNullException>(() => new MuleDbContextFactory<TestDbContext>(provider, null));
    }

    private static bool InvokeStorageHelper(string method, Exception exception)
        => InvokeStorageHelper<bool>(method, exception);

    private static T InvokeStorageHelper<T>(string method, params object[] arguments)
    {
        var methodInfo = typeof(EntityFrameworkMuleStorage<TestDbContext>).GetMethod(
            method,
            BindingFlags.Static | BindingFlags.NonPublic);
        return (T)methodInfo.Invoke(null, arguments);
    }

    private static IHost CreateHost(
        out string databasePath,
        Action<MuleEntityFrameworkOptions> configureMule = null)
    {
        databasePath = Path.Combine(Path.GetTempPath(), $"mule-ef-coverage-{Guid.NewGuid():N}.db");
        var capturedPath = databasePath;

        return Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<TestDbContext>(options => options.UseSqlite($"Data Source={capturedPath}"));
                services.AddMule(mule => mule.UseEntityFrameworkCore<TestDbContext>(configureMule));
            })
            .Build();
    }

    private static async Task EnsureDatabaseAsync(IHost host)
    {
        using var scope = host.Services.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<TestDbContext>();
        await db.Database.EnsureCreatedAsync();
    }

    private static DurableAction CreateAction(
        string value,
        DateTimeOffset createdOnUtc,
        DurableActionStatus status = DurableActionStatus.Pending,
        DateTimeOffset? lockedOnUtc = null,
        DateTimeOffset? completedOnUtc = null,
        DateTimeOffset? nextAttemptOnUtc = null,
        string deduplicationKey = null)
        => new()
        {
            Key = Key,
            Lane = "Lane-A",
            Payload = $"\"{value}\"",
            PayloadType = typeof(string).AssemblyQualifiedName,
            DeduplicationKey = deduplicationKey ?? value,
            Status = status,
            CreatedOnUtc = createdOnUtc,
            LockedOnUtc = lockedOnUtc,
            StartedOnUtc = lockedOnUtc,
            CompletedOnUtc = completedOnUtc,
            TerminalOnUtc = completedOnUtc,
            NextAttemptOnUtc = nextAttemptOnUtc,
            Attempts = status == DurableActionStatus.Failed ? 1 : 0
        };

    private static void TryDelete(string path)
    {
        try
        {
            if (File.Exists(path))
                File.Delete(path);
        }
        catch
        {
        }
    }

    private sealed class TestDbContext : DbContext
    {
        public TestDbContext(DbContextOptions<TestDbContext> options)
            : base(options)
        {
        }
    }

    private sealed class InlineFactory : IMuleDbContextFactory<TestDbContext>
    {
        private readonly DbContextOptions<TestDbContext> _options;

        public InlineFactory(DbContextOptions<TestDbContext> options)
        {
            _options = options;
        }

        public TestDbContext CreateDbContext()
            => new(_options);
    }

    private sealed class TestMuleInterceptor : SaveChangesInterceptor, IMuleEntityFrameworkInterceptor
    {
    }

    private sealed class FixedFactory<TDbContext> : IMuleDbContextFactory<TDbContext>
        where TDbContext : DbContext
    {
        private readonly TDbContext _dbContext;

        public FixedFactory(TDbContext dbContext)
        {
            _dbContext = dbContext;
        }

        public TDbContext CreateDbContext()
            => _dbContext;
    }

    private sealed class ThrowingDbContext : DbContext
    {
        public ThrowingDbContext(DbContextOptions<ThrowingDbContext> options)
            : base(options)
        {
        }

        protected override void OnModelCreating(ModelBuilder modelBuilder)
            => modelBuilder.UseMuleModel();

        public override Task<int> SaveChangesAsync(CancellationToken cancellationToken = default)
            => throw new DbUpdateException("duplicate", new InvalidOperationException("unique"));
    }

    private sealed class ConcurrencyDbContext : DbContext
    {
        public ConcurrencyDbContext(DbContextOptions<ConcurrencyDbContext> options)
            : base(options)
        {
        }

        public bool ThrowConcurrency { get; set; }

        protected override void OnModelCreating(ModelBuilder modelBuilder)
            => modelBuilder.UseMuleModel();

        public override Task<int> SaveChangesAsync(CancellationToken cancellationToken = default)
            => ThrowConcurrency
                ? throw new DbUpdateConcurrencyException("concurrency")
                : base.SaveChangesAsync(cancellationToken);
    }

    private sealed class TrackedConcurrencyDbContext : DbContext
    {
        public TrackedConcurrencyDbContext(DbContextOptions<TrackedConcurrencyDbContext> options)
            : base(options)
        {
        }

        public bool InjectConcurrencyConflict { get; set; }

        protected override void OnModelCreating(ModelBuilder modelBuilder)
            => modelBuilder.UseMuleModel();

        public override async Task<int> SaveChangesAsync(CancellationToken cancellationToken = default)
        {
            if (InjectConcurrencyConflict && ChangeTracker.Entries<DurableAction>()
                    .Any(entry => entry.State is EntityState.Modified or EntityState.Deleted))
            {
                InjectConcurrencyConflict = false;
                var entity = Model.FindEntityType(typeof(DurableAction));
                var table = entity.GetTableName();
                await Database.ExecuteSqlRawAsync($"DELETE FROM \"{table}\"", cancellationToken);
            }

            return await base.SaveChangesAsync(cancellationToken);
        }
    }
}

#pragma warning restore EF1001
#pragma warning restore EF1002
