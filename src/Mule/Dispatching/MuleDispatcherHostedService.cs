namespace Mule.Dispatching;

using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Mule.Diagnostics;

internal sealed class MuleDispatcherHostedService : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IMuleDispatchQueue _dispatchQueue;
    private readonly MuleActionExecutor _executor;
    private readonly MuleExecutionKeyCoordinator _executionKeys;
    private readonly MuleSchedulerSignal _schedulerSignal;
    private readonly MuleSettings _settings;
    private readonly MuleRuntimeMetrics _metrics;
    private readonly ILogger<MuleDispatcherHostedService> _logger;
    private readonly Dictionary<string, DateTimeOffset> _nextLanePollingOnUtc = new(StringComparer.OrdinalIgnoreCase);
    private readonly Dictionary<string, DateTimeOffset> _nextCleanupPollingOnUtc = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, int> _candidateOffsets = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, SemaphoreSlim> _keyedLaneScans = new(StringComparer.OrdinalIgnoreCase);
    private int _fairScheduleCursor;

    public MuleDispatcherHostedService(
        IServiceScopeFactory scopeFactory,
        IMuleDispatchQueue dispatchQueue,
        MuleActionExecutor executor,
        MuleSchedulerSignal schedulerSignal,
        IOptions<MuleSettings> settings,
        MuleRuntimeMetrics metrics,
        ILogger<MuleDispatcherHostedService> logger)
        : this(
            scopeFactory,
            dispatchQueue,
            executor,
            new MuleExecutionKeyCoordinator(schedulerSignal, settings),
            schedulerSignal,
            settings,
            metrics,
            logger)
    {
    }

    public MuleDispatcherHostedService(
        IServiceScopeFactory scopeFactory,
        IMuleDispatchQueue dispatchQueue,
        MuleActionExecutor executor,
        MuleExecutionKeyCoordinator executionKeys,
        MuleSchedulerSignal schedulerSignal,
        IOptions<MuleSettings> settings,
        MuleRuntimeMetrics metrics,
        ILogger<MuleDispatcherHostedService> logger)
    {
        _scopeFactory = scopeFactory ?? throw new ArgumentNullException(nameof(scopeFactory));
        _dispatchQueue = dispatchQueue ?? throw new ArgumentNullException(nameof(dispatchQueue));
        _executor = executor ?? throw new ArgumentNullException(nameof(executor));
        _executionKeys = executionKeys ?? throw new ArgumentNullException(nameof(executionKeys));
        _schedulerSignal = schedulerSignal ?? throw new ArgumentNullException(nameof(schedulerSignal));
        _settings = settings?.Value ?? throw new ArgumentNullException(nameof(settings));
        _metrics = metrics ?? throw new ArgumentNullException(nameof(metrics));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        ValidateExecutionStorage();
        var assignedLanes = GetLaneNames().ToArray();
        var queueWorkers = assignedLanes
            .SelectMany(lane => Enumerable
                .Range(0, GetWorkerCount(lane))
                .Select(_ => ProcessQueuedActionsAsync(lane, stoppingToken)))
            .Concat(Enumerable
                .Range(0, GetWorkerCount(MuleSettings.DefaultLane))
                .Select(_ => ProcessUnassignedQueuedActionsAsync(assignedLanes, stoppingToken)))
            .ToArray();
        var recoveryWorker = _settings.RecoveryMode == MuleRecoveryMode.Scheduled
            ? RecoverPendingActionsOnScheduleAsync(stoppingToken)
            : RecoverPendingActionsByPollingAsync(stoppingToken);
        var cleanupWorker = MuleCleanupPolicyResolver.GetMode(_settings) switch
        {
            MuleCleanupMode.Disabled => Task.CompletedTask,
            MuleCleanupMode.Scheduled => CleanCompletedOnScheduleAsync(stoppingToken),
            _ => CleanCompletedByPollingAsync(stoppingToken)
        };
        _executor.Start(stoppingToken);

        await Task.WhenAll(queueWorkers
            .Append(recoveryWorker)
            .Append(cleanupWorker));
    }

    private async Task ProcessQueuedActionsAsync(string lane, CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                var item = await _dispatchQueue.DequeueAsync(lane, cancellationToken);
                await DispatchQueuedActionAsync(item, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Mule queue dispatcher failed.");
            }
        }
    }

    private async Task ProcessUnassignedQueuedActionsAsync(
        IReadOnlyCollection<string> assignedLanes,
        CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                var item = await _dispatchQueue.DequeueUnassignedAsync(assignedLanes, cancellationToken);
                await DispatchQueuedActionAsync(item, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Mule fallback queue dispatcher failed.");
            }
        }
    }

    private async Task RecoverPendingActionsByPollingAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                var now = DateTimeOffset.UtcNow;
                await ClaimAndDispatchDuePendingActionsAsync(now, cancellationToken);
                await DelayUntilNextLanePollingAsync(now, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Mule recovery dispatcher failed.");
                await Task.Delay(GetDispatchInterval(), cancellationToken);
            }
        }
    }

    private async Task RecoverPendingActionsOnScheduleAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await ClaimAndDispatchPendingActionsAsync(cancellationToken);
                var nextPendingOnUtc = await GetNextPendingOnUtcAsync(cancellationToken);
                await WaitForRecoveryAsync(nextPendingOnUtc, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Mule scheduled recovery dispatcher failed.");
                await Task.Delay(GetDispatchInterval(), cancellationToken);
            }
        }
    }

    private async Task CleanCompletedByPollingAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                if (_settings.Cleanup.IsConfigured)
                    await CleanConfiguredAsync(false, cancellationToken);
                else
                    await CleanCompletedAsync(cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Mule cleanup dispatcher failed.");
            }

            await Task.Delay(GetNextCleanupPollingDelay(), cancellationToken);
        }
    }

    private async Task CleanCompletedOnScheduleAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                DateTimeOffset? nextCleanupOnUtc;
                if (_settings.Cleanup.IsConfigured)
                {
                    await CleanConfiguredAsync(true, cancellationToken);
                    nextCleanupOnUtc = await GetNextConfiguredCleanupOnUtcAsync(cancellationToken);
                }
                else
                {
                    await CleanCompletedAsync(cancellationToken);
                    nextCleanupOnUtc = await GetNextCleanupOnUtcAsync(cancellationToken);
                }
                await WaitForCleanupAsync(nextCleanupOnUtc, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Mule scheduled cleanup dispatcher failed.");
                await Task.Delay(GetCleanupInterval(), cancellationToken);
            }
        }
    }

    private async Task ClaimAndDispatchPendingActionsAsync(CancellationToken cancellationToken)
    {
        var lanes = await GetRecoveryLaneNamesAsync(DateTimeOffset.UtcNow, cancellationToken);
        await ClaimAndDispatchLanesAsync(lanes, cancellationToken);
    }

    private async Task ClaimAndDispatchDuePendingActionsAsync(DateTimeOffset now, CancellationToken cancellationToken)
    {
        var recoveryLanes = await GetRecoveryLaneNamesAsync(now, cancellationToken);
        var lanes = recoveryLanes
            .Where(lane => IsLaneDueForPolling(lane, now))
            .ToArray();

        await ClaimAndDispatchLanesAsync(lanes, cancellationToken);

        foreach (var lane in lanes)
            _nextLanePollingOnUtc[NormalizeLane(lane)] = now.Add(GetPollingInterval(lane));
    }

    private Task ClaimAndDispatchLanesAsync(IEnumerable<string> lanes, CancellationToken cancellationToken)
    {
        var selectedLanes = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var lane in lanes)
            selectedLanes.Add(NormalizeLane(lane));

        var tasks = BuildFairLaneNames(selectedLanes)
            .SelectMany(lane => Enumerable
                .Range(0, GetWorkerCount(lane))
                .Select(_ => ClaimAndDispatchLaneAsync(lane, cancellationToken)))
            .ToArray();

        return tasks.Length == 0
            ? Task.CompletedTask
            : Task.WhenAll(tasks);
    }

    private async Task<IReadOnlyCollection<string>> GetRecoveryLaneNamesAsync(
        DateTimeOffset now,
        CancellationToken cancellationToken)
    {
        using var scope = _scopeFactory.CreateScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleStorage>();
        var pendingLanes = await storage.ReadPendingLanesAsync(GetLockTimeout(), now, cancellationToken)
            ?? Array.Empty<string>();

        return GetLaneNames()
            .Concat(pendingLanes)
            .Select(NormalizeLane)
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .OrderByDescending(GetPriority)
            .ThenBy(x => x, StringComparer.OrdinalIgnoreCase)
            .ToArray();
    }

    private bool IsLaneDueForPolling(string lane, DateTimeOffset now)
        => !_nextLanePollingOnUtc.TryGetValue(NormalizeLane(lane), out var dueOnUtc) || dueOnUtc <= now;

    private async Task DelayUntilNextLanePollingAsync(DateTimeOffset now, CancellationToken cancellationToken)
    {
        var nextDueOnUtc = GetLaneNames()
            .Select(lane => _nextLanePollingOnUtc.TryGetValue(NormalizeLane(lane), out var dueOnUtc)
                ? dueOnUtc
                : now)
            .OrderBy(x => x)
            .FirstOrDefault();

        var delay = nextDueOnUtc - DateTimeOffset.UtcNow;
        if (delay <= TimeSpan.Zero)
            return;

        await Task.Delay(delay, cancellationToken);
    }

    private async Task ClaimAndDispatchLaneAsync(string lane, CancellationToken cancellationToken)
    {
        if (_executionKeys.IsEnabled)
        {
            await ReadAndDispatchKeyedLaneAsync(lane, cancellationToken);
            return;
        }

        var batches = 0;
        var actionsClaimed = 0;
        var batchRemaining = 0;

        while (!cancellationToken.IsCancellationRequested)
        {
            if (batchRemaining == 0)
            {
                if (batches >= GetMaxDrainBatchesPerCycle(lane))
                    return;

                var remainingActions = GetRemainingDrainActions(lane, actionsClaimed);
                if (remainingActions == 0)
                    return;

                batchRemaining = remainingActions == null
                    ? GetDispatchBatchSize(lane)
                    : Math.Min(GetDispatchBatchSize(lane), remainingActions.Value);
            }

            using var scope = _scopeFactory.CreateScope();
            var storage = scope.ServiceProvider.GetRequiredService<IMuleStorage>();
            // A bounded executor has room for at least one action after the wait.
            // Keep the rest pending so another replica can claim them.
            var batchSize = GetExecutionQueueCapacity(lane) > 0 ? 1 : batchRemaining;
            await _executor.WaitForCapacityAsync(lane, cancellationToken);
            var actions = await storage.ClaimPendingAsync(lane, batchSize, GetLockTimeout(), DateTimeOffset.UtcNow, cancellationToken);

            if (actions.Count == 0)
                return;

            actionsClaimed += actions.Count;
            batchRemaining -= actions.Count;
            if (batchSize > 1)
                batchRemaining = 0;
            _metrics.RecordClaimed(lane, actions.Count);
            _metrics.RecordActivationRecovered(actions.Count);

            await _executor.EnqueueRangeAsync(actions, cancellationToken);

            if (batchRemaining > 0)
                continue;

            batches++;
            if (!GetDrainUntilEmpty(lane))
                return;

            var yield = GetYieldBetweenDrainBatches(lane);
            if (yield > TimeSpan.Zero)
                await Task.Delay(yield, cancellationToken);
            else
                await Task.Yield();
        }
    }

    private async Task<DateTimeOffset?> GetNextPendingOnUtcAsync(CancellationToken cancellationToken)
    {
        using var scope = _scopeFactory.CreateScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleStorage>();
        return await storage.GetNextPendingOnUtcAsync(GetLockTimeout(), DateTimeOffset.UtcNow, cancellationToken);
    }

    private async Task DispatchQueuedActionAsync(MuleDispatchItem item, CancellationToken cancellationToken)
    {
        if (_executionKeys.IsEnabled)
        {
            await DispatchKeyedQueuedActionAsync(item, cancellationToken);
            return;
        }

        await _executor.WaitForCapacityAsync(item.Lane, cancellationToken);

        using var scope = _scopeFactory.CreateScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleStorage>();
        var action = await storage.LockAsync(item.ActionId, GetLockTimeout(), DateTimeOffset.UtcNow, cancellationToken);

        if (action == null)
            return;

        await storage.SaveChangesAsync(cancellationToken);
        _metrics.RecordClaimed(action.Lane, 1);

        await _executor.EnqueueAsync(action, cancellationToken);
    }

    private async Task DispatchKeyedQueuedActionAsync(MuleDispatchItem item, CancellationToken cancellationToken)
    {
        using var scope = _scopeFactory.CreateScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleStorage>();
        var executionStorage = RequireExecutionStorage(storage);
        var candidate = await executionStorage.FindActionAsync(item.ActionId, cancellationToken);
        if (candidate == null)
            return;

        if (!_executionKeys.TryAcquire(candidate, out var keyLease, out _))
        {
            _metrics.RecordExecutionKeyContention(item.Lane);
            _schedulerSignal.SignalRecovery();
            return;
        }

        try
        {
            await _executor.WaitForCapacityAsync(item.Lane, cancellationToken);
            var action = await storage.LockAsync(item.ActionId, GetLockTimeout(), DateTimeOffset.UtcNow, cancellationToken);
            if (action == null)
                return;

            await storage.SaveChangesAsync(cancellationToken);
            _metrics.RecordClaimed(action.Lane, 1);
            await _executor.EnqueueAsync(action, keyLease, cancellationToken);
            keyLease = null;
        }
        finally
        {
            keyLease?.Dispose();
        }
    }

    private async Task ReadAndDispatchKeyedLaneAsync(string lane, CancellationToken cancellationToken)
    {
        var normalizedLane = NormalizeLane(lane);
        var scanGate = _keyedLaneScans.GetOrAdd(normalizedLane, static _ => new SemaphoreSlim(1, 1));
        await scanGate.WaitAsync(cancellationToken);
        try
        {
            await ReadAndDispatchKeyedLaneCoreAsync(normalizedLane, cancellationToken);
        }
        finally
        {
            scanGate.Release();
        }
    }

    private async Task ReadAndDispatchKeyedLaneCoreAsync(string normalizedLane, CancellationToken cancellationToken)
    {
        var target = GetDispatchBatchSize(normalizedLane);
        var candidateBatchSize = Math.Max(target, _settings.ExecutionKeyCandidateBatchSize);
        var offset = _candidateOffsets.TryGetValue(normalizedLane, out var currentOffset) ? currentOffset : 0;
        using var scope = _scopeFactory.CreateScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleStorage>();
        var executionStorage = RequireExecutionStorage(storage);
        var candidates = await executionStorage.ReadPendingCandidatesAsync(
            normalizedLane,
            offset,
            candidateBatchSize,
            GetLockTimeout(),
            DateTimeOffset.UtcNow,
            cancellationToken);

        if (candidates.Count == 0 && offset > 0)
        {
            offset = 0;
            candidates = await executionStorage.ReadPendingCandidatesAsync(
                normalizedLane,
                offset,
                candidateBatchSize,
                GetLockTimeout(),
                DateTimeOffset.UtcNow,
                cancellationToken);
        }

        _candidateOffsets[normalizedLane] = candidates.Count < candidateBatchSize
            ? 0
            : checked(offset + candidates.Count);

        var dispatched = 0;
        var contended = false;
        foreach (var candidate in candidates)
        {
            if (dispatched >= target)
                break;

            if (!_executionKeys.TryAcquire(candidate, out var keyLease, out _))
            {
                contended = true;
                _metrics.RecordExecutionKeyContention(normalizedLane);
                continue;
            }

            try
            {
                await _executor.WaitForCapacityAsync(normalizedLane, cancellationToken);
                var action = await storage.LockAsync(candidate.Id, GetLockTimeout(), DateTimeOffset.UtcNow, cancellationToken);
                if (action == null)
                    continue;

                await storage.SaveChangesAsync(cancellationToken);
                _metrics.RecordClaimed(action.Lane, 1);
                _metrics.RecordActivationRecovered();
                await _executor.EnqueueAsync(action, keyLease, cancellationToken);
                keyLease = null;
                dispatched++;
            }
            finally
            {
                keyLease?.Dispose();
            }
        }

        if (dispatched == 0 && contended)
            await WaitForKeyContentionAsync(cancellationToken);
    }

    private async Task WaitForKeyContentionAsync(CancellationToken cancellationToken)
    {
        var delay = _settings.ExecutionKeyContentionDelay <= TimeSpan.Zero
            ? TimeSpan.FromMilliseconds(100)
            : _settings.ExecutionKeyContentionDelay;
        await WaitForSignalOrDueAsync(
            token => _schedulerSignal.WaitForRecoveryAsync(token).AsTask(),
            DateTimeOffset.UtcNow.Add(delay),
            cancellationToken);
    }

    private void ValidateExecutionStorage()
    {
        if (!_executionKeys.IsEnabled)
            return;

        using var scope = _scopeFactory.CreateScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleStorage>();
        _ = RequireExecutionStorage(storage);
    }

    private static IMuleExecutionStorage RequireExecutionStorage(IMuleStorage storage)
        => storage as IMuleExecutionStorage
            ?? throw new InvalidOperationException(
                $"Execution-key scheduling requires an IMuleExecutionStorage provider. '{storage.GetType().FullName}' does not support it.");

    private async Task CleanCompletedAsync(CancellationToken cancellationToken)
    {
        using var scope = _scopeFactory.CreateScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleStorage>();
        var deleted = await storage.CleanCompletedAsync(
            DateTimeOffset.UtcNow.Subtract(GetCompletedRetention()),
            GetCleanupBatchSize(),
            cancellationToken);

        if (deleted > 0)
            await storage.SaveChangesAsync(cancellationToken);
    }

    private async Task<DateTimeOffset?> GetNextCleanupOnUtcAsync(CancellationToken cancellationToken)
    {
        using var scope = _scopeFactory.CreateScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleStorage>();
        var oldestCompletedOnUtc = await storage.GetOldestCompletedOnUtcAsync(cancellationToken);
        return oldestCompletedOnUtc?.Add(GetCompletedRetention());
    }

    private async Task CleanConfiguredAsync(bool scheduled, CancellationToken cancellationToken)
    {
        using var scope = _scopeFactory.CreateScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleStorage>();
        var cleanupStorage = storage as IMuleCleanupStorage
            ?? throw new InvalidOperationException(
                $"Advanced cleanup requires an IMuleCleanupStorage provider. '{storage.GetType().FullName}' does not support it.");
        var now = DateTimeOffset.UtcNow;
        var partitions = await cleanupStorage.ReadCleanupPartitionsAsync(cancellationToken);
        var work = partitions
            .Select(partition => new
            {
                Partition = partition,
                Policy = MuleCleanupPolicyResolver.Resolve(_settings, partition)
            })
            .Where(x => x.Policy != null)
            .OrderBy(x => x.Partition.OldestTerminalOnUtc.Add(x.Policy.Retention))
            .ThenBy(x => x.Policy.Lane, StringComparer.OrdinalIgnoreCase)
            .ThenBy(x => x.Policy.Status)
            .ToArray();

        foreach (var item in work)
        {
            var policy = item.Policy;
            var key = CleanupPolicyKey(policy.Lane, policy.Status);
            if (scheduled)
            {
                if (item.Partition.OldestTerminalOnUtc.Add(policy.Retention) > now)
                    continue;
            }
            else if (_nextCleanupPollingOnUtc.TryGetValue(key, out var nextPoll) && nextPoll > now)
            {
                continue;
            }

            var olderThanUtc = now.Subtract(policy.Retention);
            var deleted = 0;
            for (var batch = 0; batch < policy.MaxBatchesPerCycle; batch++)
            {
                var batchDeleted = await cleanupStorage.CleanAsync(
                    new MuleCleanupRequest(policy.Lane, policy.Status, olderThanUtc, policy.BatchSize),
                    cancellationToken);
                deleted += batchDeleted;
                if (batchDeleted < policy.BatchSize)
                    break;
                if (policy.YieldBetweenBatches > TimeSpan.Zero)
                    await Task.Delay(policy.YieldBetweenBatches, cancellationToken);
            }

            if (!scheduled)
                _nextCleanupPollingOnUtc[key] = now.Add(policy.Interval);
            if (deleted > 0)
            {
                _logger.LogInformation(
                    "Mule cleanup deleted {MuleCleanupCount} {MuleCleanupStatus} actions from lane {MuleLane}.",
                    deleted,
                    policy.Status,
                    policy.Lane);
            }
        }
    }

    private async Task<DateTimeOffset?> GetNextConfiguredCleanupOnUtcAsync(CancellationToken cancellationToken)
    {
        using var scope = _scopeFactory.CreateScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleStorage>();
        var cleanupStorage = storage as IMuleCleanupStorage
            ?? throw new InvalidOperationException(
                $"Advanced cleanup requires an IMuleCleanupStorage provider. '{storage.GetType().FullName}' does not support it.");
        var partitions = await cleanupStorage.ReadCleanupPartitionsAsync(cancellationToken);
        return partitions
            .Select(partition => new
            {
                Partition = partition,
                Policy = MuleCleanupPolicyResolver.Resolve(_settings, partition)
            })
            .Where(x => x.Policy != null)
            .Select(x => (DateTimeOffset?)x.Partition.OldestTerminalOnUtc.Add(x.Policy.Retention))
            .OrderBy(x => x)
            .FirstOrDefault();
    }

    private TimeSpan GetNextCleanupPollingDelay()
    {
        var now = DateTimeOffset.UtcNow;
        var next = _nextCleanupPollingOnUtc.Count == 0
            ? now.Add(MuleCleanupPolicyResolver.GetDefaultInterval(_settings))
            : _nextCleanupPollingOnUtc.Values.Min();
        var delay = next.Subtract(now);
        return delay <= TimeSpan.Zero ? TimeSpan.FromMilliseconds(1) : delay;
    }

    private static string CleanupPolicyKey(string lane, DurableActionStatus status)
        => $"{lane}\u001f{(int)status}";

    private async Task WaitForRecoveryAsync(DateTimeOffset? dueOnUtc, CancellationToken cancellationToken)
    {
        if (dueOnUtc == null)
        {
            await _schedulerSignal.WaitForRecoveryAsync(cancellationToken);
            return;
        }

        await WaitForSignalOrDueAsync(
            token => _schedulerSignal.WaitForRecoveryAsync(token).AsTask(),
            dueOnUtc.Value,
            cancellationToken);
    }

    private async Task WaitForCleanupAsync(DateTimeOffset? dueOnUtc, CancellationToken cancellationToken)
    {
        if (dueOnUtc == null)
        {
            await _schedulerSignal.WaitForCleanupAsync(cancellationToken);
            return;
        }

        await WaitForSignalOrDueAsync(
            token => _schedulerSignal.WaitForCleanupAsync(token).AsTask(),
            dueOnUtc.Value,
            cancellationToken);
    }

    private static async Task WaitForSignalOrDueAsync(
        Func<CancellationToken, Task> waitForSignal,
        DateTimeOffset dueOnUtc,
        CancellationToken cancellationToken)
    {
        var delay = dueOnUtc - DateTimeOffset.UtcNow;

        if (delay <= TimeSpan.Zero)
            return;

        using var signalCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var signalTask = waitForSignal(signalCancellation.Token);
        var delayTask = Task.Delay(delay, cancellationToken);
        var completed = await Task.WhenAny(signalTask, delayTask);

        if (completed == signalTask)
            await signalTask;
        else
            await signalCancellation.CancelAsync();
    }

    private TimeSpan GetDispatchInterval()
        => _settings.DispatchInterval <= TimeSpan.Zero ? TimeSpan.FromMinutes(1) : _settings.DispatchInterval;

    private TimeSpan GetCleanupInterval()
        => _settings.CleanupInterval <= TimeSpan.Zero ? TimeSpan.FromMinutes(10) : _settings.CleanupInterval;

    private TimeSpan GetCompletedRetention()
        => _settings.CompletedRetention <= TimeSpan.Zero ? TimeSpan.FromDays(1) : _settings.CompletedRetention;

    private IReadOnlyCollection<string> GetLaneNames()
        => new[] { MuleSettings.DefaultLane }
            .Concat(_settings.Lanes.Keys)
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .OrderByDescending(GetPriority)
            .ThenBy(x => x, StringComparer.OrdinalIgnoreCase)
            .ToArray();

    private IReadOnlyCollection<string> GetFairLaneNames()
        => BuildFairLaneNames(GetLaneNames());

    private IReadOnlyCollection<string> BuildFairLaneNames(IEnumerable<string> lanes)
    {
        var schedule = lanes
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .SelectMany(lane => Enumerable.Repeat(lane, GetWeight(lane)))
            .ToArray();

        if (schedule.Length == 0)
            return Array.Empty<string>();

        var start = Math.Abs(Interlocked.Increment(ref _fairScheduleCursor) % schedule.Length);
        return schedule
            .Skip(start)
            .Concat(schedule.Take(start))
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .ToArray();
    }

    private MuleLaneSettings GetLaneSettings(string lane)
        => _settings.Lanes.TryGetValue(NormalizeLane(lane), out var settings) ? settings : null;

    private int GetWorkerCount(string lane)
    {
        var laneValue = GetLaneSettings(lane)?.WorkerCount;
        return Math.Max(1, laneValue > 0 ? laneValue.Value : _settings.WorkerCount);
    }

    private int GetDispatchBatchSize(string lane)
    {
        var laneValue = GetLaneSettings(lane)?.DispatchBatchSize;
        return Math.Max(1, laneValue > 0 ? laneValue.Value : _settings.DispatchBatchSize);
    }

    private int GetExecutionQueueCapacity(string lane)
    {
        var laneValue = GetLaneSettings(lane)?.ExecutionQueueCapacity;
        return Math.Max(0, laneValue > 0 ? laneValue.Value : _settings.ExecutionQueueCapacity);
    }

    private int GetPriority(string lane)
        => GetLaneSettings(lane)?.Priority ?? 0;

    private int GetWeight(string lane)
    {
        var settings = GetLaneSettings(lane);
        var weight = settings?.Weight > 0 ? settings.Weight : Math.Max(1, settings?.Priority ?? 1);
        return Math.Clamp(weight, 1, 100);
    }

    private int GetMaxDrainBatchesPerCycle(string lane)
    {
        var laneValue = GetLaneSettings(lane)?.MaxDrainBatchesPerCycle;
        var configured = laneValue > 0 ? laneValue.Value : _settings.MaxDrainBatchesPerCycle;

        if (GetDrainUntilEmpty(lane) && configured <= 1)
            return int.MaxValue;

        return Math.Max(1, configured);
    }

    private int? GetRemainingDrainActions(string lane, int actionsClaimed)
    {
        var laneValue = GetLaneSettings(lane)?.MaxDrainActionsPerCycle;
        var maxActions = laneValue > 0 ? laneValue.Value : _settings.MaxDrainActionsPerCycle;

        if (maxActions <= 0)
            return null;

        return Math.Max(0, maxActions - actionsClaimed);
    }

    private bool GetDrainUntilEmpty(string lane)
        => GetLaneSettings(lane)?.DrainUntilEmpty ?? _settings.DrainUntilEmpty;

    private TimeSpan GetYieldBetweenDrainBatches(string lane)
    {
        var laneValue = GetLaneSettings(lane)?.YieldBetweenDrainBatches;
        return laneValue > TimeSpan.Zero ? laneValue.Value : _settings.YieldBetweenDrainBatches;
    }

    private TimeSpan GetPollingInterval(string lane)
    {
        var laneInterval = GetLaneSettings(lane)?.PollingInterval;
        var interval = laneInterval > TimeSpan.Zero ? laneInterval.Value : _settings.DispatchInterval;
        return interval <= TimeSpan.Zero ? TimeSpan.FromMinutes(1) : interval;
    }

    private int GetCleanupBatchSize()
        => Math.Max(1, _settings.CleanupBatchSize);

    private TimeSpan GetLockTimeout()
        => _settings.LockTimeout <= TimeSpan.Zero ? TimeSpan.FromMinutes(5) : _settings.LockTimeout;

    private static string NormalizeLane(string lane)
        => string.IsNullOrWhiteSpace(lane) ? MuleSettings.DefaultLane : lane;
}
