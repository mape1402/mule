namespace Mule.Results;

internal sealed class InMemoryMuleResultsStorage : IMuleResultsStorage
{
    private readonly object _gate = new();
    private readonly Dictionary<Ulid, MuleActionResult> _results = [];
    private readonly Dictionary<Ulid, List<MuleActionProgress>> _progress = [];

    public ValueTask<MuleActionProgress> AddProgressAsync(
        MuleActionProgress progress,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(progress);
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_progress.TryGetValue(progress.ActionId, out var entries))
            {
                entries = [];
                _progress[progress.ActionId] = entries;
            }
            progress.Sequence = entries.Count == 0 ? 1 : entries[^1].Sequence + 1;
            var stored = Clone(progress);
            entries.Add(stored);
            return ValueTask.FromResult(Clone(stored));
        }
    }

    public ValueTask<MuleActionResult> UpsertResultAsync(
        MuleActionResult result,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(result);
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            var stored = Clone(result);
            if (_results.TryGetValue(result.ActionId, out var existing))
                stored.CreatedOnUtc = existing.CreatedOnUtc;
            _results[result.ActionId] = stored;
            return ValueTask.FromResult(Clone(stored));
        }
    }

    public ValueTask<MuleActionResult> GetResultAsync(
        Ulid actionId,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
            return ValueTask.FromResult(_results.TryGetValue(actionId, out var result) ? Clone(result) : null);
    }

    public ValueTask<IReadOnlyCollection<MuleActionProgress>> GetProgressAsync(
        Ulid actionId,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
            return ValueTask.FromResult<IReadOnlyCollection<MuleActionProgress>>(
                _progress.TryGetValue(actionId, out var entries)
                    ? entries.Select(Clone).ToArray()
                    : Array.Empty<MuleActionProgress>());
    }

    private static MuleActionResult Clone(MuleActionResult value) => new()
    {
        ActionId = value.ActionId,
        ResultType = value.ResultType,
        ResultVersion = value.ResultVersion,
        Payload = value.Payload,
        CreatedOnUtc = value.CreatedOnUtc,
        UpdatedOnUtc = value.UpdatedOnUtc
    };

    private static MuleActionProgress Clone(MuleActionProgress value) => new()
    {
        Id = value.Id,
        ActionId = value.ActionId,
        Sequence = value.Sequence,
        Percent = value.Percent,
        Message = value.Message,
        ProgressType = value.ProgressType,
        ProgressVersion = value.ProgressVersion,
        Payload = value.Payload,
        OccurredOnUtc = value.OccurredOnUtc
    };
}
