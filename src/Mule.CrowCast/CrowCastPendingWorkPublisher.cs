namespace Mule.CrowCast;

using System.Threading.Channels;
using global::CrowCast;
using global::CrowCast.Membership;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Mule.Dispatching;

internal sealed class CrowCastPendingWorkPublisher : BackgroundService, IMulePendingWorkNotifier
{
    private readonly ICrowCast _crowCast;
    private readonly MuleCrowCastOptions _options;
    private readonly ILogger<CrowCastPendingWorkPublisher> _logger;
    private readonly Channel<MulePendingWork> _buffer;

    public CrowCastPendingWorkPublisher(
        ICrowCast crowCast,
        IOptions<MuleCrowCastOptions> options,
        ILogger<CrowCastPendingWorkPublisher> logger)
    {
        _crowCast = crowCast ?? throw new ArgumentNullException(nameof(crowCast));
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _buffer = Channel.CreateBounded<MulePendingWork>(new BoundedChannelOptions(_options.BufferCapacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
            SingleWriter = false
        });
    }

    public bool TryNotify(MulePendingWork work)
    {
        ArgumentNullException.ThrowIfNull(work);
        return IsEnabled(work.Reason) && _buffer.Writer.TryWrite(work);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            while (true)
            {
                var first = await _buffer.Reader.ReadAsync(stoppingToken);

                if (_options.BatchWindow > TimeSpan.Zero)
                    await Task.Delay(_options.BatchWindow, stoppingToken);

                var batch = new List<MulePendingWork>(Math.Min(_options.BatchSize, 512)) { first };
                while (batch.Count < _options.BatchSize && _buffer.Reader.TryRead(out var work))
                    batch.Add(work);

                await PublishAsync(batch, stoppingToken);
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    internal async Task PublishAsync(
        IReadOnlyCollection<MulePendingWork> work,
        CancellationToken cancellationToken)
    {
        var targets = _crowCast.Members
            .Where(member => member.Status == CrowCastMemberStatus.Alive && member.Identity != _crowCast.LocalNode)
            .Select(member => member.Identity)
            .Distinct()
            .ToArray();
        if (targets.Length == 0)
            return;

        var batches = work
            .GroupBy(item => SelectTarget(item.ActionId, targets))
            .ToArray();
        foreach (var targetBatch in batches)
        {
            var message = new MulePendingWorkBatchV1(
                _options.StorageNamespace,
                targetBatch.Select(ToMessage).ToArray());
            try
            {
                await _crowCast.PublishToMemberAsync(message, targetBatch.Key, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception exception)
            {
                _logger.LogWarning(
                    exception,
                    "Mule could not publish {MulePendingWorkCount} pending work signals to CrowCast member {CrowCastMember}.",
                    targetBatch.Count(),
                    targetBatch.Key);
            }
        }
    }

    internal static CrowCastNodeIdentity SelectTarget(
        Ulid actionId,
        IReadOnlyCollection<CrowCastNodeIdentity> targets)
    {
        if (targets == null || targets.Count == 0)
            throw new ArgumentException("At least one CrowCast target is required.", nameof(targets));

        CrowCastNodeIdentity selected = null;
        var selectedScore = ulong.MinValue;
        foreach (var target in targets)
        {
            var score = Score(actionId, target);
            if (IsPreferredCandidate(target, score, selected, selectedScore))
            {
                selected = target;
                selectedScore = score;
            }
        }

        return selected;
    }

    internal static bool IsPreferredCandidate(
        CrowCastNodeIdentity candidate,
        ulong candidateScore,
        CrowCastNodeIdentity selected,
        ulong selectedScore)
        => selected == null || candidateScore > selectedScore ||
           (candidateScore == selectedScore && candidate.CompareTo(selected) < 0);

    private bool IsEnabled(MulePendingWorkReason reason) => reason switch
    {
        MulePendingWorkReason.QueueOverflow => _options.NotifyOnQueueOverflow,
        MulePendingWorkReason.Retry => _options.NotifyOnRetry,
        MulePendingWorkReason.Deferred => _options.NotifyOnDeferral,
        _ => true
    };

    private static MulePendingWorkItemV1 ToMessage(MulePendingWork work)
        => new(work.ActionId.ToString(), work.Lane, work.AvailableOnUtc, (int)work.Reason);

    private static ulong Score(Ulid actionId, CrowCastNodeIdentity target)
    {
        const ulong offset = 14695981039346656037UL;
        const ulong prime = 1099511628211UL;
        var hash = offset;
        foreach (var character in actionId.ToString())
        {
            hash ^= character;
            hash *= prime;
        }

        hash ^= '|';
        hash *= prime;

        Span<byte> identity = stackalloc byte[32];
        target.NodeId.Value.TryWriteBytes(identity[..16]);
        target.Generation.Value.TryWriteBytes(identity[16..]);
        foreach (var value in identity)
        {
            hash ^= value;
            hash *= prime;
        }

        return hash;
    }
}
