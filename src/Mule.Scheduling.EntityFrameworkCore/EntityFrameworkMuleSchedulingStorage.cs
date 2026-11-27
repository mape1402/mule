namespace Mule.Scheduling.EntityFrameworkCore;

using Microsoft.EntityFrameworkCore;

internal sealed class EntityFrameworkMuleSchedulingStorage<TDbContext> : IMuleSchedulingStorage
    where TDbContext : DbContext
{
    private readonly TDbContext _dbContext;

    public EntityFrameworkMuleSchedulingStorage(TDbContext dbContext)
        => _dbContext = dbContext ?? throw new ArgumentNullException(nameof(dbContext));

    private DbSet<MuleSchedule> Schedules => _dbContext.Set<MuleSchedule>();
    private DbSet<MuleTaskOccurrence> Occurrences => _dbContext.Set<MuleTaskOccurrence>();

    public async ValueTask<MuleSchedule> UpsertScheduleAsync(MuleSchedule schedule, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(schedule);
        var existing = await Schedules.SingleOrDefaultAsync(x => x.Name == schedule.Name, cancellationToken);
        if (existing == null)
            await Schedules.AddAsync(schedule, cancellationToken);
        else
        {
            if (existing.TaskKey != schedule.TaskKey)
                throw new InvalidOperationException($"Schedule '{schedule.Name}' is already assigned to task '{existing.TaskKey}'.");
            CopyDefinition(schedule, existing);
            existing.Revision++;
            existing.ConcurrencyToken = Ulid.NewUlid();
            schedule = existing;
        }

        try
        {
            await _dbContext.SaveChangesAsync(cancellationToken);
            return Clone(schedule);
        }
        catch (DbUpdateException) when (existing == null)
        {
            _dbContext.ChangeTracker.Clear();
            var winner = await Schedules.AsNoTracking().SingleAsync(x => x.Name == schedule.Name, cancellationToken);
            if (winner.TaskKey != schedule.TaskKey)
                throw new InvalidOperationException($"Schedule '{schedule.Name}' is already assigned to task '{winner.TaskKey}'.");
            return winner;
        }
    }

    public async ValueTask<MuleTaskOccurrence> AddOccurrenceAsync(MuleTaskOccurrence occurrence, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(occurrence);
        var existing = await Occurrences.AsNoTracking().SingleOrDefaultAsync(x => x.Name == occurrence.Name, cancellationToken);
        if (existing != null)
        {
            EnsureSameTask(occurrence, existing);
            return existing;
        }

        await Occurrences.AddAsync(occurrence, cancellationToken);
        try
        {
            await _dbContext.SaveChangesAsync(cancellationToken);
            return Clone(occurrence);
        }
        catch (DbUpdateException)
        {
            _dbContext.ChangeTracker.Clear();
            existing = await Occurrences.AsNoTracking().SingleAsync(x => x.Name == occurrence.Name, cancellationToken);
            EnsureSameTask(occurrence, existing);
            return existing;
        }
    }

    public async ValueTask<MuleSchedule> FindScheduleAsync(MuleTaskName name, CancellationToken cancellationToken = default)
        => await Schedules.AsNoTracking().SingleOrDefaultAsync(x => x.Name == name, cancellationToken);

    public async ValueTask<MuleTaskOccurrence> FindOccurrenceAsync(Ulid occurrenceId, CancellationToken cancellationToken = default)
        => await Occurrences.AsNoTracking().SingleOrDefaultAsync(x => x.Id == occurrenceId, cancellationToken);

    public async ValueTask<MuleSchedule> UpdateScheduleStateAsync(
        MuleTaskName name,
        MuleScheduleStatus status,
        DateTimeOffset? nextOccurrenceOnUtc,
        DateTimeOffset now,
        CancellationToken cancellationToken = default)
    {
        _dbContext.ChangeTracker.Clear();
        var schedule = await Schedules.SingleOrDefaultAsync(x => x.Name == name, cancellationToken)
            ?? throw new InvalidOperationException($"Schedule '{name}' was not found.");
        schedule.Status = status;
        schedule.NextOccurrenceOnUtc = nextOccurrenceOnUtc;
        schedule.UpdatedOnUtc = now;
        schedule.Revision++;
        schedule.ConcurrencyToken = Ulid.NewUlid();
        if (!await TrySaveAsync(cancellationToken))
            throw new DbUpdateConcurrencyException($"Schedule '{name}' changed concurrently.");
        return Clone(schedule);
    }

    public async ValueTask<bool> DeleteScheduleAsync(
        MuleTaskName name,
        CancellationToken cancellationToken = default)
    {
        _dbContext.ChangeTracker.Clear();
        var schedule = await Schedules.SingleOrDefaultAsync(x => x.Name == name, cancellationToken);
        if (schedule == null) return false;
        if (await HasActiveOccurrenceAsync(schedule.Id, cancellationToken))
            throw new InvalidOperationException($"Schedule '{name}' has active occurrences and cannot be deleted.");
        Schedules.Remove(schedule);
        await _dbContext.SaveChangesAsync(cancellationToken);
        return true;
    }

    public async ValueTask<IReadOnlyCollection<MuleSchedule>> ClaimDueSchedulesAsync(
        DateTimeOffset now,
        string owner,
        int batchSize,
        TimeSpan lockTimeout,
        CancellationToken cancellationToken = default)
    {
        var ids = await Schedules.AsNoTracking()
            .Where(x => x.Status == MuleScheduleStatus.Active
                        && x.NextOccurrenceOnUtc <= now
                        && (x.ClaimToken == null || x.ClaimExpiresOnUtc <= now))
            .OrderBy(x => x.Id)
            .Take(Math.Max(1, batchSize))
            .Select(x => x.Id)
            .ToArrayAsync(cancellationToken);
        var claimed = new List<MuleSchedule>(ids.Length);
        foreach (var id in ids)
        {
            _dbContext.ChangeTracker.Clear();
            var schedule = await Schedules.SingleOrDefaultAsync(x => x.Id == id, cancellationToken);
            if (!CanClaimSchedule(schedule, now)) continue;
            schedule.ClaimOwner = owner;
            schedule.ClaimToken = Ulid.NewUlid();
            schedule.ClaimExpiresOnUtc = now.Add(lockTimeout);
            schedule.ConcurrencyToken = Ulid.NewUlid();
            if (await TrySaveAsync(cancellationToken)) claimed.Add(Clone(schedule));
        }
        return claimed;
    }

    public async ValueTask<DateTimeOffset?> GetNextScheduleOnUtcAsync(DateTimeOffset now, CancellationToken cancellationToken = default)
    {
        var values = await Schedules.AsNoTracking()
            .Where(x => x.Status == MuleScheduleStatus.Active
                        && x.NextOccurrenceOnUtc != null
                        && (x.ClaimToken == null || x.ClaimExpiresOnUtc <= now))
            .Select(x => x.NextOccurrenceOnUtc)
            .ToArrayAsync(cancellationToken);
        return values.OrderBy(x => x).FirstOrDefault();
    }

    public async ValueTask<DateTimeOffset?> GetNextOccurrenceOnUtcAsync(DateTimeOffset now, CancellationToken cancellationToken = default)
    {
        var values = await Occurrences.AsNoTracking()
            .Where(x => x.Status == MuleTaskOccurrenceStatus.Pending
                        || x.Status == MuleTaskOccurrenceStatus.Claimed && x.ClaimExpiresOnUtc <= now)
            .Select(x => (DateTimeOffset?)x.NotBeforeUtc)
            .ToArrayAsync(cancellationToken);
        return values.OrderBy(x => x).FirstOrDefault();
    }

    public async ValueTask<bool> AdvanceScheduleAsync(
        Ulid scheduleId,
        Ulid claimToken,
        DateTimeOffset? nextOccurrenceOnUtc,
        int generatedOccurrences,
        MuleScheduleStatus status,
        DateTimeOffset now,
        CancellationToken cancellationToken = default)
    {
        _dbContext.ChangeTracker.Clear();
        var schedule = await Schedules.SingleOrDefaultAsync(x => x.Id == scheduleId, cancellationToken);
        if (schedule == null || !HasClaim(schedule.ClaimToken, claimToken)) return false;
        schedule.NextOccurrenceOnUtc = nextOccurrenceOnUtc;
        schedule.Occurrences += generatedOccurrences;
        schedule.Status = status;
        schedule.ClaimOwner = null;
        schedule.ClaimToken = null;
        schedule.ClaimExpiresOnUtc = null;
        schedule.UpdatedOnUtc = now;
        schedule.ConcurrencyToken = Ulid.NewUlid();
        return await TrySaveAsync(cancellationToken);
    }

    public async ValueTask<IReadOnlyCollection<MuleTaskOccurrence>> ClaimPendingOccurrencesAsync(
        DateTimeOffset now,
        string owner,
        int batchSize,
        TimeSpan lockTimeout,
        CancellationToken cancellationToken = default)
    {
        var ids = await Occurrences.AsNoTracking()
            .Where(x => x.NotBeforeUtc <= now
                        && (x.Status == MuleTaskOccurrenceStatus.Pending
                            || x.Status == MuleTaskOccurrenceStatus.Claimed && x.ClaimExpiresOnUtc <= now)
                        && (x.ScheduleId == null
                            || x.Overlap == MuleOverlapPolicy.Allow
                            || !Occurrences.Any(other =>
                                other.Id != x.Id
                                && other.ScheduleId == x.ScheduleId
                                && (other.Status == MuleTaskOccurrenceStatus.Pending
                                    || other.Status == MuleTaskOccurrenceStatus.Claimed
                                    || other.Status == MuleTaskOccurrenceStatus.Materializing
                                    || other.Status == MuleTaskOccurrenceStatus.Enqueued
                                    || other.Status == MuleTaskOccurrenceStatus.Running)
                                && other.ScheduledOnUtc < x.ScheduledOnUtc)))
            .OrderBy(x => x.Id)
            .Take(Math.Max(1, batchSize))
            .Select(x => x.Id)
            .ToArrayAsync(cancellationToken);
        var claimed = new List<MuleTaskOccurrence>(ids.Length);
        foreach (var id in ids)
        {
            _dbContext.ChangeTracker.Clear();
            var occurrence = await Occurrences.SingleOrDefaultAsync(x => x.Id == id, cancellationToken);
            if (!CanClaimOccurrence(occurrence, now)) continue;
            occurrence.Status = MuleTaskOccurrenceStatus.Claimed;
            occurrence.ClaimOwner = owner;
            occurrence.ClaimToken = Ulid.NewUlid();
            occurrence.ClaimExpiresOnUtc = now.Add(lockTimeout);
            occurrence.UpdatedOnUtc = now;
            occurrence.ConcurrencyToken = Ulid.NewUlid();
            if (await TrySaveAsync(cancellationToken)) claimed.Add(Clone(occurrence));
        }
        return claimed;
    }

    public ValueTask<bool> MarkOccurrenceEnqueuedAsync(
        Ulid occurrenceId,
        Ulid claimToken,
        Ulid actionId,
        DateTimeOffset now,
        CancellationToken cancellationToken = default)
        => UpdateOccurrenceAsync(occurrenceId, claimToken, occurrence =>
        {
            occurrence.ActionId = actionId;
            if (occurrence.Status == MuleTaskOccurrenceStatus.Claimed)
                occurrence.Status = MuleTaskOccurrenceStatus.Enqueued;
            occurrence.ClaimOwner = null;
            occurrence.ClaimToken = null;
            occurrence.ClaimExpiresOnUtc = null;
        }, now, cancellationToken);

    public ValueTask<bool> ReleaseOccurrenceAsync(
        Ulid occurrenceId,
        Ulid claimToken,
        DateTimeOffset notBeforeUtc,
        string error,
        DateTimeOffset now,
        CancellationToken cancellationToken = default)
        => UpdateOccurrenceAsync(occurrenceId, claimToken, occurrence =>
        {
            occurrence.Status = MuleTaskOccurrenceStatus.Pending;
            occurrence.NotBeforeUtc = notBeforeUtc;
            occurrence.MaterializationAttempts++;
            occurrence.LastError = error;
            occurrence.ClaimOwner = null;
            occurrence.ClaimToken = null;
            occurrence.ClaimExpiresOnUtc = null;
        }, now, cancellationToken);

    public async ValueTask MarkOccurrenceRunningAsync(
        Ulid occurrenceId,
        Ulid actionId,
        DateTimeOffset now,
        CancellationToken cancellationToken = default)
        => await UpdateOccurrenceAsync(occurrenceId, null, occurrence =>
        {
            if (IsTerminal(occurrence.Status)) return;
            occurrence.ActionId = actionId;
            occurrence.Status = MuleTaskOccurrenceStatus.Running;
        }, now, cancellationToken);

    public async ValueTask MarkOccurrenceRetryingAsync(
        Ulid occurrenceId,
        Ulid actionId,
        string error,
        DateTimeOffset now,
        CancellationToken cancellationToken = default)
        => await UpdateOccurrenceAsync(occurrenceId, null, occurrence =>
        {
            if (IsTerminal(occurrence.Status)) return;
            occurrence.ActionId = actionId;
            occurrence.Status = MuleTaskOccurrenceStatus.Enqueued;
            occurrence.LastError = error;
        }, now, cancellationToken);

    public async ValueTask MarkOccurrenceCompletedAsync(Ulid occurrenceId, DateTimeOffset now, CancellationToken cancellationToken = default)
        => await UpdateOccurrenceAsync(occurrenceId, null, occurrence =>
        {
            if (IsTerminal(occurrence.Status)) return;
            occurrence.Status = MuleTaskOccurrenceStatus.Completed;
            occurrence.CompletedOnUtc = now;
        }, now, cancellationToken);

    public async ValueTask MarkOccurrenceFailedAsync(Ulid occurrenceId, string error, DateTimeOffset now, CancellationToken cancellationToken = default)
        => await UpdateOccurrenceAsync(occurrenceId, null, occurrence =>
        {
            if (IsTerminal(occurrence.Status)) return;
            occurrence.Status = MuleTaskOccurrenceStatus.Failed;
            occurrence.LastError = error;
            occurrence.CompletedOnUtc = now;
        }, now, cancellationToken);

    public async ValueTask<bool> HasActiveOccurrenceAsync(Ulid scheduleId, CancellationToken cancellationToken = default)
        => await Occurrences.AsNoTracking().AnyAsync(
            x => x.ScheduleId == scheduleId
                 && (x.Status == MuleTaskOccurrenceStatus.Pending
                     || x.Status == MuleTaskOccurrenceStatus.Claimed
                     || x.Status == MuleTaskOccurrenceStatus.Materializing
                     || x.Status == MuleTaskOccurrenceStatus.Enqueued
                     || x.Status == MuleTaskOccurrenceStatus.Running),
            cancellationToken);

    public async ValueTask<int> CleanOccurrencesAsync(
        DateTimeOffset olderThanUtc,
        int batchSize,
        CancellationToken cancellationToken = default)
    {
        var items = await Occurrences
            .Where(x => x.Status != MuleTaskOccurrenceStatus.Pending
                        && x.Status != MuleTaskOccurrenceStatus.Claimed
                        && x.Status != MuleTaskOccurrenceStatus.Materializing
                        && x.Status != MuleTaskOccurrenceStatus.Enqueued
                        && x.Status != MuleTaskOccurrenceStatus.Running
                        && x.UpdatedOnUtc < olderThanUtc)
            .OrderBy(x => x.Id)
            .Take(Math.Max(1, batchSize))
            .ToArrayAsync(cancellationToken);
        if (items.Length == 0) return 0;
        Occurrences.RemoveRange(items);
        await _dbContext.SaveChangesAsync(cancellationToken);
        return items.Length;
    }

    private async ValueTask<bool> UpdateOccurrenceAsync(
        Ulid occurrenceId,
        Ulid? claimToken,
        Action<MuleTaskOccurrence> update,
        DateTimeOffset now,
        CancellationToken cancellationToken)
    {
        for (var attempt = 0; attempt < 5; attempt++)
        {
            _dbContext.ChangeTracker.Clear();
            var occurrence = await Occurrences.SingleOrDefaultAsync(x => x.Id == occurrenceId, cancellationToken);
            if (occurrence == null) return false;
            if (claimToken is { } expected && !HasClaim(occurrence.ClaimToken, expected)) return false;
            update(occurrence);
            occurrence.UpdatedOnUtc = now;
            occurrence.ConcurrencyToken = Ulid.NewUlid();
            if (await TrySaveAsync(cancellationToken)) return true;
            if (claimToken != null) return false;
        }
        return false;
    }

    internal static bool CanClaimSchedule(MuleSchedule schedule, DateTimeOffset now)
    {
        if (schedule == null) return false;
        if (schedule.Status != MuleScheduleStatus.Active) return false;
        if (schedule.NextOccurrenceOnUtc is not { } next || next > now) return false;
        if (schedule.ClaimToken == null) return true;
        return schedule.ClaimExpiresOnUtc <= now;
    }

    internal static bool CanClaimOccurrence(MuleTaskOccurrence occurrence, DateTimeOffset now)
    {
        if (occurrence == null) return false;
        if (occurrence.NotBeforeUtc > now) return false;
        if (occurrence.Status == MuleTaskOccurrenceStatus.Pending) return true;
        if (occurrence.Status != MuleTaskOccurrenceStatus.Claimed) return false;
        return occurrence.ClaimExpiresOnUtc <= now;
    }

    internal static bool HasClaim(Ulid? actual, Ulid expected)
        => actual.HasValue && actual.Value == expected;

    private async Task<bool> TrySaveAsync(CancellationToken cancellationToken)
    {
        try
        {
            await _dbContext.SaveChangesAsync(cancellationToken);
            return true;
        }
        catch (DbUpdateConcurrencyException)
        {
            _dbContext.ChangeTracker.Clear();
            return false;
        }
    }

    private static void EnsureSameTask(MuleTaskOccurrence requested, MuleTaskOccurrence existing)
    {
        if (requested.TaskKey != existing.TaskKey)
            throw new InvalidOperationException($"Occurrence '{requested.Name}' is already assigned to task '{existing.TaskKey}'.");
    }

    private static bool IsTerminal(MuleTaskOccurrenceStatus status)
        => status is MuleTaskOccurrenceStatus.Completed
            or MuleTaskOccurrenceStatus.Failed
            or MuleTaskOccurrenceStatus.Skipped;

    private static void CopyDefinition(MuleSchedule source, MuleSchedule target)
    {
        target.Request = source.Request;
        target.RequestVersion = source.RequestVersion;
        target.Cron = source.Cron;
        target.CronFormat = source.CronFormat;
        target.TimeZone = source.TimeZone;
        target.Lane = source.Lane;
        target.Tenant = source.Tenant;
        target.Resource = source.Resource;
        target.Misfire = source.Misfire;
        target.Overlap = source.Overlap;
        target.MaxCatchUpOccurrences = source.MaxCatchUpOccurrences;
        target.MaxMisfireLookback = source.MaxMisfireLookback;
        target.MaxJitter = source.MaxJitter;
        target.StartsOnUtc = source.StartsOnUtc;
        target.EndsOnUtc = source.EndsOnUtc;
        target.MaxOccurrences = source.MaxOccurrences;
        target.Status = source.Status;
        target.Source = source.Source;
        target.NextOccurrenceOnUtc = source.NextOccurrenceOnUtc;
        target.UpdatedOnUtc = source.UpdatedOnUtc;
    }

    private static MuleSchedule Clone(MuleSchedule source) => new()
    {
        Id = source.Id, ConcurrencyToken = source.ConcurrencyToken, Name = source.Name, TaskKey = source.TaskKey,
        Request = source.Request, RequestVersion = source.RequestVersion, Cron = source.Cron, CronFormat = source.CronFormat,
        TimeZone = source.TimeZone, Lane = source.Lane, Tenant = source.Tenant, Resource = source.Resource,
        Misfire = source.Misfire, Overlap = source.Overlap,
        MaxCatchUpOccurrences = source.MaxCatchUpOccurrences, MaxMisfireLookback = source.MaxMisfireLookback,
        MaxJitter = source.MaxJitter, StartsOnUtc = source.StartsOnUtc, EndsOnUtc = source.EndsOnUtc,
        MaxOccurrences = source.MaxOccurrences, Occurrences = source.Occurrences, Status = source.Status, Source = source.Source,
        Revision = source.Revision, NextOccurrenceOnUtc = source.NextOccurrenceOnUtc, ClaimOwner = source.ClaimOwner,
        ClaimToken = source.ClaimToken, ClaimExpiresOnUtc = source.ClaimExpiresOnUtc,
        CreatedOnUtc = source.CreatedOnUtc, UpdatedOnUtc = source.UpdatedOnUtc
    };

    private static MuleTaskOccurrence Clone(MuleTaskOccurrence source) => new()
    {
        Id = source.Id, ConcurrencyToken = source.ConcurrencyToken, ScheduleId = source.ScheduleId,
        ScheduleRevision = source.ScheduleRevision, Name = source.Name, TaskKey = source.TaskKey, Request = source.Request,
        RequestVersion = source.RequestVersion, Source = source.Source, Status = source.Status,
        ScheduledOnUtc = source.ScheduledOnUtc, NotBeforeUtc = source.NotBeforeUtc, Lane = source.Lane,
        Tenant = source.Tenant, Resource = source.Resource,
        Overlap = source.Overlap, CorrelationId = source.CorrelationId, Metadata = source.Metadata, ActionId = source.ActionId,
        ClaimOwner = source.ClaimOwner, ClaimToken = source.ClaimToken, ClaimExpiresOnUtc = source.ClaimExpiresOnUtc,
        MaterializationAttempts = source.MaterializationAttempts, LastError = source.LastError,
        CreatedOnUtc = source.CreatedOnUtc, UpdatedOnUtc = source.UpdatedOnUtc, CompletedOnUtc = source.CompletedOnUtc
    };
}
