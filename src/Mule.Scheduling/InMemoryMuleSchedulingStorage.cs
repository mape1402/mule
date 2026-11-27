namespace Mule.Scheduling;

internal sealed class InMemoryMuleSchedulingStorage : IMuleSchedulingStorage
{
    private readonly object _gate = new();
    private readonly Dictionary<Ulid, MuleSchedule> _schedules = new();
    private readonly Dictionary<MuleTaskName, Ulid> _scheduleNames = new();
    private readonly Dictionary<Ulid, MuleTaskOccurrence> _occurrences = new();
    private readonly Dictionary<MuleTaskName, Ulid> _occurrenceNames = new();

    public ValueTask<MuleSchedule> UpsertScheduleAsync(MuleSchedule schedule, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(schedule);
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (_scheduleNames.TryGetValue(schedule.Name, out var existingId))
            {
                var existing = _schedules[existingId];
                if (existing.TaskKey != schedule.TaskKey)
                    throw new InvalidOperationException($"Schedule '{schedule.Name}' is already assigned to task '{existing.TaskKey}'.");
                schedule.Id = existing.Id;
                schedule.CreatedOnUtc = existing.CreatedOnUtc;
                schedule.Occurrences = existing.Occurrences;
                schedule.Revision = existing.Revision + 1;
                schedule.ConcurrencyToken = Ulid.NewUlid();
            }
            _schedules[schedule.Id] = Clone(schedule);
            _scheduleNames[schedule.Name] = schedule.Id;
            return ValueTask.FromResult(Clone(schedule));
        }
    }

    public ValueTask<MuleTaskOccurrence> AddOccurrenceAsync(MuleTaskOccurrence occurrence, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(occurrence);
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (_occurrenceNames.TryGetValue(occurrence.Name, out var existingId))
            {
                var existing = _occurrences[existingId];
                if (existing.TaskKey != occurrence.TaskKey)
                    throw new InvalidOperationException($"Occurrence '{occurrence.Name}' is already assigned to task '{existing.TaskKey}'.");
                return ValueTask.FromResult(Clone(existing));
            }
            _occurrences.Add(occurrence.Id, Clone(occurrence));
            _occurrenceNames.Add(occurrence.Name, occurrence.Id);
            return ValueTask.FromResult(Clone(occurrence));
        }
    }

    public ValueTask<MuleSchedule> FindScheduleAsync(MuleTaskName name, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
            return ValueTask.FromResult(_scheduleNames.TryGetValue(name, out var id) ? Clone(_schedules[id]) : null);
    }

    public ValueTask<MuleTaskOccurrence> FindOccurrenceAsync(Ulid occurrenceId, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
            return ValueTask.FromResult(_occurrences.TryGetValue(occurrenceId, out var value) ? Clone(value) : null);
    }

    public ValueTask<MuleSchedule> UpdateScheduleStateAsync(
        MuleTaskName name,
        MuleScheduleStatus status,
        DateTimeOffset? nextOccurrenceOnUtc,
        DateTimeOffset now,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_scheduleNames.TryGetValue(name, out var id))
                throw new InvalidOperationException($"Schedule '{name}' was not found.");
            var schedule = _schedules[id];
            schedule.Status = status;
            schedule.NextOccurrenceOnUtc = nextOccurrenceOnUtc;
            schedule.UpdatedOnUtc = now;
            schedule.Revision++;
            schedule.ConcurrencyToken = Ulid.NewUlid();
            return ValueTask.FromResult(Clone(schedule));
        }
    }

    public ValueTask<bool> DeleteScheduleAsync(MuleTaskName name, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_scheduleNames.TryGetValue(name, out var id)) return ValueTask.FromResult(false);
            if (_occurrences.Values.Any(x => x.ScheduleId == id && IsActive(x.Status)))
                throw new InvalidOperationException($"Schedule '{name}' has active occurrences and cannot be deleted.");
            _scheduleNames.Remove(name);
            _schedules.Remove(id);
            return ValueTask.FromResult(true);
        }
    }

    public ValueTask<IReadOnlyCollection<MuleSchedule>> ClaimDueSchedulesAsync(
        DateTimeOffset now,
        string owner,
        int batchSize,
        TimeSpan lockTimeout,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            var due = _schedules.Values
                .Where(x => x.Status == MuleScheduleStatus.Active
                            && x.NextOccurrenceOnUtc <= now
                            && (x.ClaimToken == null || x.ClaimExpiresOnUtc <= now))
                .OrderBy(x => x.NextOccurrenceOnUtc)
                .Take(Math.Max(1, batchSize))
                .ToArray();
            foreach (var schedule in due)
            {
                schedule.ClaimOwner = owner;
                schedule.ClaimToken = Ulid.NewUlid();
                schedule.ClaimExpiresOnUtc = now.Add(lockTimeout);
                schedule.ConcurrencyToken = Ulid.NewUlid();
            }
            return ValueTask.FromResult<IReadOnlyCollection<MuleSchedule>>(due.Select(Clone).ToArray());
        }
    }

    public ValueTask<DateTimeOffset?> GetNextScheduleOnUtcAsync(DateTimeOffset now, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            var value = _schedules.Values
                .Where(x => x.Status == MuleScheduleStatus.Active
                            && x.NextOccurrenceOnUtc != null
                            && (x.ClaimToken == null || x.ClaimExpiresOnUtc <= now))
                .OrderBy(x => x.NextOccurrenceOnUtc)
                .Select(x => x.NextOccurrenceOnUtc)
                .FirstOrDefault();
            return ValueTask.FromResult(value);
        }
    }

    public ValueTask<DateTimeOffset?> GetNextOccurrenceOnUtcAsync(DateTimeOffset now, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            var value = _occurrences.Values
                .Where(x => x.Status == MuleTaskOccurrenceStatus.Pending
                            || x.Status == MuleTaskOccurrenceStatus.Claimed && x.ClaimExpiresOnUtc <= now)
                .OrderBy(x => x.NotBeforeUtc)
                .Select(x => (DateTimeOffset?)x.NotBeforeUtc)
                .FirstOrDefault();
            return ValueTask.FromResult(value);
        }
    }

    public ValueTask<bool> AdvanceScheduleAsync(
        Ulid scheduleId,
        Ulid claimToken,
        DateTimeOffset? nextOccurrenceOnUtc,
        int generatedOccurrences,
        MuleScheduleStatus status,
        DateTimeOffset now,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_schedules.TryGetValue(scheduleId, out var schedule) || schedule.ClaimToken != claimToken)
                return ValueTask.FromResult(false);
            schedule.NextOccurrenceOnUtc = nextOccurrenceOnUtc;
            schedule.Occurrences += generatedOccurrences;
            schedule.Status = status;
            schedule.ClaimOwner = null;
            schedule.ClaimToken = null;
            schedule.ClaimExpiresOnUtc = null;
            schedule.UpdatedOnUtc = now;
            schedule.ConcurrencyToken = Ulid.NewUlid();
            return ValueTask.FromResult(true);
        }
    }

    public ValueTask<IReadOnlyCollection<MuleTaskOccurrence>> ClaimPendingOccurrencesAsync(
        DateTimeOffset now,
        string owner,
        int batchSize,
        TimeSpan lockTimeout,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            var candidates = _occurrences.Values
                .Where(x => x.NotBeforeUtc <= now
                            && (x.Status == MuleTaskOccurrenceStatus.Pending
                                || x.Status == MuleTaskOccurrenceStatus.Claimed && x.ClaimExpiresOnUtc <= now))
                .OrderBy(x => x.NotBeforeUtc)
                .ThenBy(x => x.Id)
                .ToArray();
            var pending = candidates
                .Where(CanClaim)
                .Take(Math.Max(1, batchSize))
                .ToArray();
            foreach (var occurrence in pending)
            {
                occurrence.Status = MuleTaskOccurrenceStatus.Claimed;
                occurrence.ClaimOwner = owner;
                occurrence.ClaimToken = Ulid.NewUlid();
                occurrence.ClaimExpiresOnUtc = now.Add(lockTimeout);
                occurrence.UpdatedOnUtc = now;
                occurrence.ConcurrencyToken = Ulid.NewUlid();
            }
            return ValueTask.FromResult<IReadOnlyCollection<MuleTaskOccurrence>>(pending.Select(Clone).ToArray());

            bool CanClaim(MuleTaskOccurrence candidate)
            {
                if (candidate.ScheduleId == null || candidate.Overlap == MuleOverlapPolicy.Allow)
                    return true;

                return !_occurrences.Values.Any(other =>
                    other.Id != candidate.Id
                    && other.ScheduleId == candidate.ScheduleId
                    && IsActive(other.Status)
                    && (other.ScheduledOnUtc < candidate.ScheduledOnUtc
                        || other.ScheduledOnUtc == candidate.ScheduledOnUtc && other.Id.CompareTo(candidate.Id) < 0));
            }
        }
    }

    public ValueTask<bool> MarkOccurrenceEnqueuedAsync(
        Ulid occurrenceId,
        Ulid claimToken,
        Ulid actionId,
        DateTimeOffset now,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_occurrences.TryGetValue(occurrenceId, out var occurrence) || occurrence.ClaimToken != claimToken)
                return ValueTask.FromResult(false);
            occurrence.ActionId = actionId;
            if (occurrence.Status == MuleTaskOccurrenceStatus.Claimed)
                occurrence.Status = MuleTaskOccurrenceStatus.Enqueued;
            occurrence.ClaimOwner = null;
            occurrence.ClaimToken = null;
            occurrence.ClaimExpiresOnUtc = null;
            occurrence.UpdatedOnUtc = now;
            occurrence.ConcurrencyToken = Ulid.NewUlid();
            return ValueTask.FromResult(true);
        }
    }

    public ValueTask<bool> ReleaseOccurrenceAsync(
        Ulid occurrenceId,
        Ulid claimToken,
        DateTimeOffset notBeforeUtc,
        string error,
        DateTimeOffset now,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_occurrences.TryGetValue(occurrenceId, out var occurrence) || occurrence.ClaimToken != claimToken)
                return ValueTask.FromResult(false);
            occurrence.Status = MuleTaskOccurrenceStatus.Pending;
            occurrence.NotBeforeUtc = notBeforeUtc;
            occurrence.MaterializationAttempts++;
            occurrence.LastError = error;
            occurrence.ClaimOwner = null;
            occurrence.ClaimToken = null;
            occurrence.ClaimExpiresOnUtc = null;
            occurrence.UpdatedOnUtc = now;
            occurrence.ConcurrencyToken = Ulid.NewUlid();
            return ValueTask.FromResult(true);
        }
    }

    public ValueTask MarkOccurrenceRunningAsync(
        Ulid occurrenceId,
        Ulid actionId,
        DateTimeOffset now,
        CancellationToken cancellationToken = default)
        => UpdateOccurrenceAsync(occurrenceId, value =>
        {
            if (!IsActive(value.Status)) return false;
            value.ActionId = actionId;
            value.Status = MuleTaskOccurrenceStatus.Running;
            return true;
        }, now, null, cancellationToken);

    public ValueTask MarkOccurrenceRetryingAsync(
        Ulid occurrenceId,
        Ulid actionId,
        string error,
        DateTimeOffset now,
        CancellationToken cancellationToken = default)
        => UpdateOccurrenceAsync(occurrenceId, value =>
        {
            if (!IsActive(value.Status)) return false;
            value.ActionId = actionId;
            value.Status = MuleTaskOccurrenceStatus.Enqueued;
            value.LastError = error;
            return true;
        }, now, null, cancellationToken);

    public ValueTask MarkOccurrenceCompletedAsync(Ulid occurrenceId, DateTimeOffset now, CancellationToken cancellationToken = default)
        => UpdateOccurrenceAsync(occurrenceId, value =>
        {
            if (!IsActive(value.Status)) return false;
            value.Status = MuleTaskOccurrenceStatus.Completed;
            return true;
        }, now, now, cancellationToken);

    public ValueTask MarkOccurrenceFailedAsync(Ulid occurrenceId, string error, DateTimeOffset now, CancellationToken cancellationToken = default)
        => UpdateOccurrenceAsync(occurrenceId, value =>
        {
            if (!IsActive(value.Status)) return false;
            value.Status = MuleTaskOccurrenceStatus.Failed;
            value.LastError = error;
            return true;
        }, now, now, cancellationToken);

    public ValueTask<bool> HasActiveOccurrenceAsync(Ulid scheduleId, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
            return ValueTask.FromResult(_occurrences.Values.Any(x => x.ScheduleId == scheduleId && IsActive(x.Status)));
    }

    public ValueTask<int> CleanOccurrencesAsync(DateTimeOffset olderThanUtc, int batchSize, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            var ids = _occurrences.Values
                .Where(x => !IsActive(x.Status) && x.UpdatedOnUtc < olderThanUtc)
                .OrderBy(x => x.UpdatedOnUtc)
                .Take(Math.Max(1, batchSize))
                .Select(x => x.Id)
                .ToArray();
            foreach (var id in ids)
            {
                _occurrenceNames.Remove(_occurrences[id].Name);
                _occurrences.Remove(id);
            }
            return ValueTask.FromResult(ids.Length);
        }
    }

    private ValueTask UpdateOccurrenceAsync(
        Ulid occurrenceId,
        Func<MuleTaskOccurrence, bool> update,
        DateTimeOffset now,
        DateTimeOffset? completedOnUtc,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_occurrences.TryGetValue(occurrenceId, out var occurrence)) return ValueTask.CompletedTask;
            if (!update(occurrence)) return ValueTask.CompletedTask;
            occurrence.CompletedOnUtc = completedOnUtc;
            occurrence.UpdatedOnUtc = now;
            occurrence.ConcurrencyToken = Ulid.NewUlid();
            return ValueTask.CompletedTask;
        }
    }

    private static bool IsActive(MuleTaskOccurrenceStatus status)
        => status is MuleTaskOccurrenceStatus.Pending
            or MuleTaskOccurrenceStatus.Claimed
            or MuleTaskOccurrenceStatus.Materializing
            or MuleTaskOccurrenceStatus.Enqueued
            or MuleTaskOccurrenceStatus.Running;

    private static MuleSchedule Clone(MuleSchedule value) => new()
    {
        Id = value.Id,
        ConcurrencyToken = value.ConcurrencyToken,
        Name = value.Name,
        TaskKey = value.TaskKey,
        Request = value.Request,
        RequestVersion = value.RequestVersion,
        Cron = value.Cron,
        CronFormat = value.CronFormat,
        TimeZone = value.TimeZone,
        Lane = value.Lane,
        Misfire = value.Misfire,
        Overlap = value.Overlap,
        MaxCatchUpOccurrences = value.MaxCatchUpOccurrences,
        MaxMisfireLookback = value.MaxMisfireLookback,
        MaxJitter = value.MaxJitter,
        StartsOnUtc = value.StartsOnUtc,
        EndsOnUtc = value.EndsOnUtc,
        MaxOccurrences = value.MaxOccurrences,
        Occurrences = value.Occurrences,
        Status = value.Status,
        Source = value.Source,
        Revision = value.Revision,
        NextOccurrenceOnUtc = value.NextOccurrenceOnUtc,
        ClaimOwner = value.ClaimOwner,
        ClaimToken = value.ClaimToken,
        ClaimExpiresOnUtc = value.ClaimExpiresOnUtc,
        CreatedOnUtc = value.CreatedOnUtc,
        UpdatedOnUtc = value.UpdatedOnUtc
    };

    private static MuleTaskOccurrence Clone(MuleTaskOccurrence value) => new()
    {
        Id = value.Id,
        ConcurrencyToken = value.ConcurrencyToken,
        ScheduleId = value.ScheduleId,
        ScheduleRevision = value.ScheduleRevision,
        Name = value.Name,
        TaskKey = value.TaskKey,
        Request = value.Request,
        RequestVersion = value.RequestVersion,
        Source = value.Source,
        Status = value.Status,
        ScheduledOnUtc = value.ScheduledOnUtc,
        NotBeforeUtc = value.NotBeforeUtc,
        Lane = value.Lane,
        Overlap = value.Overlap,
        CorrelationId = value.CorrelationId,
        Metadata = value.Metadata,
        ActionId = value.ActionId,
        ClaimOwner = value.ClaimOwner,
        ClaimToken = value.ClaimToken,
        ClaimExpiresOnUtc = value.ClaimExpiresOnUtc,
        MaterializationAttempts = value.MaterializationAttempts,
        LastError = value.LastError,
        CreatedOnUtc = value.CreatedOnUtc,
        UpdatedOnUtc = value.UpdatedOnUtc,
        CompletedOnUtc = value.CompletedOnUtc
    };
}
