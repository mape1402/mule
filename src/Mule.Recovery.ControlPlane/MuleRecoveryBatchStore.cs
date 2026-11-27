namespace Mule.Recovery.ControlPlane;

using System.Collections.Concurrent;
using Microsoft.Extensions.Options;

internal sealed class MuleRecoveryBatchStore
{
    private readonly ConcurrentDictionary<Ulid, MuleRecoveryBatch> _batches = new();
    private readonly MuleRecoveryWorkbenchOptions _options;

    public MuleRecoveryBatchStore(IOptions<MuleRecoveryWorkbenchOptions> options)
        => _options = options?.Value ?? throw new ArgumentNullException(nameof(options));

    public void Set(MuleRecoveryBatch batch)
    {
        _batches[batch.BatchId] = batch;
        var maximum = Math.Max(1, _options.MaximumTrackedBatches);
        foreach (var expired in _batches.Values.OrderByDescending(item => item.CreatedOnUtc).Skip(maximum))
            _batches.TryRemove(expired.BatchId, out _);
    }

    public bool TryGet(Ulid batchId, out MuleRecoveryBatch batch)
        => _batches.TryGetValue(batchId, out batch);

    public IReadOnlyCollection<MuleRecoveryBatch> GetRecent()
        => _batches.Values.OrderByDescending(item => item.CreatedOnUtc).ToArray();
}
