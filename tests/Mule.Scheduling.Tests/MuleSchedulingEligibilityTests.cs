namespace Mule.Scheduling.Tests;

using Mule.Scheduling;

public sealed class MuleSchedulingEligibilityTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 27, 18, 0, 0, TimeSpan.Zero);

    [Fact]
    public void ScheduleClaimsRequireActiveDueAndAvailableWork()
    {
        var schedule = Schedule();
        Assert.True(MuleSchedulingEligibility.CanClaimSchedule(schedule, Now));

        schedule.Status = MuleScheduleStatus.Paused;
        Assert.False(MuleSchedulingEligibility.CanClaimSchedule(schedule, Now));
        schedule.Status = MuleScheduleStatus.Active;
        schedule.NextOccurrenceOnUtc = null;
        Assert.False(MuleSchedulingEligibility.CanClaimSchedule(schedule, Now));
        schedule.NextOccurrenceOnUtc = Now.AddSeconds(1);
        Assert.False(MuleSchedulingEligibility.CanClaimSchedule(schedule, Now));
        schedule.NextOccurrenceOnUtc = Now;
        schedule.ClaimToken = Ulid.NewUlid();
        schedule.ClaimExpiresOnUtc = null;
        Assert.False(MuleSchedulingEligibility.CanClaimSchedule(schedule, Now));
        schedule.ClaimExpiresOnUtc = Now.AddSeconds(1);
        Assert.False(MuleSchedulingEligibility.CanClaimSchedule(schedule, Now));
        schedule.ClaimExpiresOnUtc = Now;
        Assert.True(MuleSchedulingEligibility.CanClaimSchedule(schedule, Now));
    }

    [Fact]
    public void ScheduleDiscoveryIncludesFutureWorkButHonorsLeases()
    {
        var schedule = Schedule();
        schedule.NextOccurrenceOnUtc = Now.AddDays(1);
        Assert.True(MuleSchedulingEligibility.CanDiscoverSchedule(schedule, Now));

        schedule.Status = MuleScheduleStatus.Disabled;
        Assert.False(MuleSchedulingEligibility.CanDiscoverSchedule(schedule, Now));
        schedule.Status = MuleScheduleStatus.Active;
        schedule.NextOccurrenceOnUtc = null;
        Assert.False(MuleSchedulingEligibility.CanDiscoverSchedule(schedule, Now));
        schedule.NextOccurrenceOnUtc = Now;
        schedule.ClaimToken = Ulid.NewUlid();
        schedule.ClaimExpiresOnUtc = null;
        Assert.False(MuleSchedulingEligibility.CanDiscoverSchedule(schedule, Now));
        schedule.ClaimExpiresOnUtc = Now.AddSeconds(1);
        Assert.False(MuleSchedulingEligibility.CanDiscoverSchedule(schedule, Now));
        schedule.ClaimExpiresOnUtc = Now;
        Assert.True(MuleSchedulingEligibility.CanDiscoverSchedule(schedule, Now));
    }

    [Fact]
    public void OccurrenceRecoveryRequiresPendingOrExpiredClaimedWork()
    {
        var occurrence = Occurrence();
        Assert.True(MuleSchedulingEligibility.CanRecoverOccurrence(occurrence, Now));
        Assert.True(MuleSchedulingEligibility.CanClaimOccurrence(occurrence, Now));

        occurrence.NotBeforeUtc = Now.AddSeconds(1);
        Assert.False(MuleSchedulingEligibility.CanClaimOccurrence(occurrence, Now));
        occurrence.NotBeforeUtc = Now;
        occurrence.Status = MuleTaskOccurrenceStatus.Completed;
        Assert.False(MuleSchedulingEligibility.CanRecoverOccurrence(occurrence, Now));
        occurrence.Status = MuleTaskOccurrenceStatus.Claimed;
        occurrence.ClaimExpiresOnUtc = null;
        Assert.False(MuleSchedulingEligibility.CanRecoverOccurrence(occurrence, Now));
        occurrence.ClaimExpiresOnUtc = Now.AddSeconds(1);
        Assert.False(MuleSchedulingEligibility.CanRecoverOccurrence(occurrence, Now));
        occurrence.ClaimExpiresOnUtc = Now;
        Assert.True(MuleSchedulingEligibility.CanRecoverOccurrence(occurrence, Now));
    }

    [Fact]
    public void ClaimAndScheduleIdentityChecksAreExact()
    {
        var token = Ulid.NewUlid();
        var scheduleId = Ulid.NewUlid();
        var schedule = Schedule();
        var occurrence = Occurrence();
        occurrence.ScheduleId = scheduleId;

        Assert.False(MuleSchedulingEligibility.MatchesClaim(schedule, token));
        Assert.False(MuleSchedulingEligibility.MatchesClaim(occurrence, token));
        schedule.ClaimToken = token;
        occurrence.ClaimToken = token;
        Assert.True(MuleSchedulingEligibility.MatchesClaim(schedule, token));
        Assert.True(MuleSchedulingEligibility.MatchesClaim(occurrence, token));
        Assert.False(MuleSchedulingEligibility.MatchesClaim(schedule, Ulid.NewUlid()));
        Assert.False(MuleSchedulingEligibility.MatchesClaim(occurrence, Ulid.NewUlid()));
        Assert.True(MuleSchedulingEligibility.IsActiveForSchedule(occurrence, scheduleId));
        Assert.False(MuleSchedulingEligibility.IsActiveForSchedule(occurrence, Ulid.NewUlid()));
        occurrence.ScheduleId = null;
        Assert.False(MuleSchedulingEligibility.IsActiveForSchedule(occurrence, scheduleId));
        occurrence.ScheduleId = scheduleId;
        occurrence.Status = MuleTaskOccurrenceStatus.Failed;
        Assert.False(MuleSchedulingEligibility.IsActiveForSchedule(occurrence, scheduleId));
    }

    [Theory]
    [InlineData(MuleTaskOccurrenceStatus.Pending, true)]
    [InlineData(MuleTaskOccurrenceStatus.Claimed, true)]
    [InlineData(MuleTaskOccurrenceStatus.Materializing, true)]
    [InlineData(MuleTaskOccurrenceStatus.Enqueued, true)]
    [InlineData(MuleTaskOccurrenceStatus.Running, true)]
    [InlineData(MuleTaskOccurrenceStatus.Skipped, false)]
    [InlineData(MuleTaskOccurrenceStatus.Completed, false)]
    [InlineData(MuleTaskOccurrenceStatus.Failed, false)]
    [InlineData(MuleTaskOccurrenceStatus.Cancelled, false)]
    [InlineData(MuleTaskOccurrenceStatus.Faulted, false)]
    public void ActiveStatusClassificationIsExplicit(MuleTaskOccurrenceStatus status, bool expected)
        => Assert.Equal(expected, MuleSchedulingEligibility.IsActive(status));

    private static MuleSchedule Schedule() => new()
    {
        Status = MuleScheduleStatus.Active,
        NextOccurrenceOnUtc = Now
    };

    private static MuleTaskOccurrence Occurrence() => new()
    {
        Status = MuleTaskOccurrenceStatus.Pending,
        NotBeforeUtc = Now
    };
}
