namespace Mule.Results;

public interface IMuleResultsStorage
{
    ValueTask<MuleActionProgress> AddProgressAsync(
        MuleActionProgress progress,
        CancellationToken cancellationToken = default);

    ValueTask<MuleActionResult> UpsertResultAsync(
        MuleActionResult result,
        CancellationToken cancellationToken = default);

    ValueTask<MuleActionResult> GetResultAsync(
        Ulid actionId,
        CancellationToken cancellationToken = default);

    ValueTask<IReadOnlyCollection<MuleActionProgress>> GetProgressAsync(
        Ulid actionId,
        CancellationToken cancellationToken = default);
}
