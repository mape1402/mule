namespace Mule.Scheduling;

internal static class MuleSchedulingEligibility
{
    public static bool CanClaimSchedule(MuleSchedule schedule, DateTimeOffset now)
    {
        if (schedule.Status != MuleScheduleStatus.Active) return false;
        if (schedule.NextOccurrenceOnUtc is not { } next || next > now) return false;
        if (schedule.ClaimToken == null) return true;
        if (schedule.ClaimExpiresOnUtc is not { } expires) return false;
        return expires <= now;
    }

    public static bool CanDiscoverSchedule(MuleSchedule schedule, DateTimeOffset now)
    {
        if (schedule.Status != MuleScheduleStatus.Active) return false;
        if (schedule.NextOccurrenceOnUtc == null) return false;
        if (schedule.ClaimToken == null) return true;
        if (schedule.ClaimExpiresOnUtc is not { } expires) return false;
        return expires <= now;
    }

    public static bool CanRecoverOccurrence(MuleTaskOccurrence occurrence, DateTimeOffset now)
    {
        if (occurrence.Status == MuleTaskOccurrenceStatus.Pending) return true;
        if (occurrence.Status != MuleTaskOccurrenceStatus.Claimed) return false;
        if (occurrence.ClaimExpiresOnUtc is not { } expires) return false;
        return expires <= now;
    }

    public static bool CanClaimOccurrence(MuleTaskOccurrence occurrence, DateTimeOffset now)
        => occurrence.NotBeforeUtc <= now && CanRecoverOccurrence(occurrence, now);

    public static bool MatchesClaim(MuleSchedule schedule, Ulid claimToken)
        => schedule.ClaimToken.HasValue && schedule.ClaimToken.Value == claimToken;

    public static bool MatchesClaim(MuleTaskOccurrence occurrence, Ulid claimToken)
        => occurrence.ClaimToken.HasValue && occurrence.ClaimToken.Value == claimToken;

    public static bool IsActiveForSchedule(MuleTaskOccurrence occurrence, Ulid scheduleId)
    {
        if (occurrence.ScheduleId is not { } occurrenceScheduleId) return false;
        if (occurrenceScheduleId != scheduleId) return false;
        return IsActive(occurrence.Status);
    }

    public static bool IsActive(MuleTaskOccurrenceStatus status)
        => status is MuleTaskOccurrenceStatus.Pending
            or MuleTaskOccurrenceStatus.Claimed
            or MuleTaskOccurrenceStatus.Materializing
            or MuleTaskOccurrenceStatus.Enqueued
            or MuleTaskOccurrenceStatus.Running;
}
