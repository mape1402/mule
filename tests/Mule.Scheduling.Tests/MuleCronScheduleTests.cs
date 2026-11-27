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
