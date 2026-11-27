namespace Mule.Results.EntityFrameworkCore;

using Microsoft.EntityFrameworkCore;

internal sealed class EntityFrameworkMuleResultsStorage<TDbContext> : IMuleResultsStorage
    where TDbContext : DbContext
{
    private readonly TDbContext _dbContext;

    public EntityFrameworkMuleResultsStorage(TDbContext dbContext)
        => _dbContext = dbContext ?? throw new ArgumentNullException(nameof(dbContext));

    public async ValueTask<MuleActionProgress> AddProgressAsync(
        MuleActionProgress progress,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(progress);
        progress.Sequence = (await _dbContext.Set<MuleActionProgress>()
            .Where(x => x.ActionId == progress.ActionId)
            .Select(x => (long?)x.Sequence)
            .MaxAsync(cancellationToken) ?? 0) + 1;
        await _dbContext.AddAsync(progress, cancellationToken);
        await _dbContext.SaveChangesAsync(cancellationToken);
        return Clone(progress);
    }

    public async ValueTask<MuleActionResult> UpsertResultAsync(
        MuleActionResult result,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(result);
        var existing = await _dbContext.Set<MuleActionResult>()
            .SingleOrDefaultAsync(x => x.ActionId == result.ActionId, cancellationToken);
        if (existing == null)
        {
            await _dbContext.AddAsync(result, cancellationToken);
            existing = result;
        }
        else
        {
            existing.ResultType = result.ResultType;
            existing.ResultVersion = result.ResultVersion;
            existing.Payload = result.Payload;
            existing.UpdatedOnUtc = result.UpdatedOnUtc;
        }
        await _dbContext.SaveChangesAsync(cancellationToken);
        return Clone(existing);
    }

    public async ValueTask<MuleActionResult> GetResultAsync(
        Ulid actionId,
        CancellationToken cancellationToken = default)
        => await _dbContext.Set<MuleActionResult>().AsNoTracking()
            .SingleOrDefaultAsync(x => x.ActionId == actionId, cancellationToken);

    public async ValueTask<IReadOnlyCollection<MuleActionProgress>> GetProgressAsync(
        Ulid actionId,
        CancellationToken cancellationToken = default)
        => await _dbContext.Set<MuleActionProgress>().AsNoTracking()
            .Where(x => x.ActionId == actionId)
            .OrderBy(x => x.Sequence)
            .ToArrayAsync(cancellationToken);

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
