namespace Mule.Scheduling.Tests;

using Cronos;
using Mule.Scheduling;

public sealed class MuleCronScheduleTests
{
    [Fact]
    public void StandardCronReturnsTheNextUtcOccurrence()
    {
        var options = new MuleTaskScheduleOptions { Cron = "*/5 * * * *" };

        var next = MuleCronSchedule.GetNext(
            MuleTaskName.From("reports.every-five-minutes"),
            options,
            new DateTimeOffset(2026, 11, 27, 12, 1, 0, TimeSpan.Zero));

        Assert.Equal(new DateTimeOffset(2026, 11, 27, 12, 5, 0, TimeSpan.Zero), next);
    }

    [Fact]
    public void SecondsStartsEndsAndDeterministicJitterAreApplied()
    {
        var start = new DateTimeOffset(2026, 11, 27, 12, 0, 0, TimeSpan.Zero);
        var options = new MuleTaskScheduleOptions
        {
            Cron = "*/10 * * * * *",
            CronFormat = MuleCronFormat.IncludeSeconds,
            StartsOnUtc = start.AddSeconds(15),
            EndsOnUtc = start.AddSeconds(45),
            MaxJitter = TimeSpan.FromSeconds(3)
        };

        var first = MuleCronSchedule.GetNext(MuleTaskName.From("reports.jittered"), options, start);
        var second = MuleCronSchedule.GetNext(MuleTaskName.From("reports.jittered"), options, start);

        Assert.Equal(first, second);
        Assert.InRange(first!.Value, start.AddSeconds(20), start.AddSeconds(23));
        Assert.Null(MuleCronSchedule.GetNext(MuleTaskName.From("reports.jittered"), options, start.AddSeconds(45)));
    }

    [Fact]
    public void EndBoundaryClampsJitterAndCronCanHaveNoFutureOccurrence()
    {
        var start = new DateTimeOffset(2026, 11, 27, 12, 0, 0, TimeSpan.Zero);
        var end = start.AddSeconds(10).AddTicks(1);
        var bounded = new MuleTaskScheduleOptions
        {
            Cron = "*/10 * * * * *",
            CronFormat = MuleCronFormat.IncludeSeconds,
            EndsOnUtc = end,
            MaxJitter = TimeSpan.FromHours(1)
        };
        var unbounded = new MuleTaskScheduleOptions
        {
            Cron = "*/10 * * * * *",
            CronFormat = MuleCronFormat.IncludeSeconds,
            MaxJitter = TimeSpan.FromSeconds(1)
        };

        Assert.Equal(end, MuleCronSchedule.GetNext(MuleTaskName.From("reports.clamped"), bounded, start));
        Assert.True(MuleCronSchedule.GetNext(MuleTaskName.From("reports.unbounded"), unbounded, start) > start);
        Assert.Null(MuleCronSchedule.GetNext(
            MuleTaskName.From("reports.exhausted-calendar"),
            new MuleTaskScheduleOptions { Cron = "0 0 29 2 *" },
            new DateTimeOffset(9999, 12, 30, 0, 0, 0, TimeSpan.Zero)));

        var generousEnd = new MuleTaskScheduleOptions
        {
            Cron = "*/10 * * * * *",
            CronFormat = MuleCronFormat.IncludeSeconds,
            EndsOnUtc = start.AddMinutes(1)
        };
        Assert.Equal(start.AddSeconds(10), MuleCronSchedule.GetNext(
            MuleTaskName.From("reports.with-generous-end"), generousEnd, start));
    }

    [Theory]
    [MemberData(nameof(InvalidOptions))]
    public void InvalidOptionsAreRejected(MuleTaskScheduleOptions options, Type exceptionType)
        => Assert.Throws(exceptionType, () => MuleCronSchedule.Validate(options));

    public static TheoryData<MuleTaskScheduleOptions, Type> InvalidOptions() => new()
    {
        { new() { Cron = null }, typeof(ArgumentException) },
        { new() { Cron = "* * * * *", TimeZone = " " }, typeof(ArgumentException) },
        { new() { Cron = "* * * * *", Lane = "" }, typeof(ArgumentException) },
        { new() { Cron = "* * * * *", RequestVersion = 0 }, typeof(ArgumentOutOfRangeException) },
        { new() { Cron = "* * * * *", MaxCatchUpOccurrences = 0 }, typeof(ArgumentOutOfRangeException) },
        { new() { Cron = "* * * * *", MaxMisfireLookback = TimeSpan.FromSeconds(-1) }, typeof(ArgumentOutOfRangeException) },
        { new() { Cron = "* * * * *", MaxJitter = TimeSpan.FromSeconds(-1) }, typeof(ArgumentOutOfRangeException) },
        { new() { Cron = "* * * * *", MaxOccurrences = 0 }, typeof(ArgumentOutOfRangeException) },
        { new() { Cron = "* * * * *", StartsOnUtc = DateTimeOffset.UtcNow, EndsOnUtc = DateTimeOffset.UtcNow.AddDays(-1) }, typeof(ArgumentException) },
        { new() { Cron = "not cron" }, typeof(CronFormatException) },
        { new() { Cron = "* * * * *", TimeZone = "missing/time-zone" }, typeof(TimeZoneNotFoundException) }
    };
}
