namespace Mule.Scheduling.Tests;

using Microsoft.Extensions.DependencyInjection;
using Mule.Scheduling;

public sealed class SchedulingContractTests
{
    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData(" ")]
    [InlineData("invalid key")]
    [InlineData("invalid/key")]
    public void TaskKeyRejectsInvalidValues(string value)
        => Assert.Throws<ArgumentException>(() => MuleTaskKey.From(value));

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData(" ")]
    [InlineData("invalid name")]
    [InlineData("invalid/name")]
    public void TaskNameRejectsInvalidValues(string value)
        => Assert.Throws<ArgumentException>(() => MuleTaskName.From(value));

    [Fact]
    public void TypedIdentifiersUseOrdinalValueEquality()
    {
        var key = MuleTaskKey.From("billing.statement:v1");
        var sameKey = new MuleTaskKey("billing.statement:v1");
        var otherKey = MuleTaskKey.From("billing.statement:v2");
        var name = MuleTaskName.From("tenant_1.monthly-statement");
        var sameName = new MuleTaskName("tenant_1.monthly-statement");
        var otherName = MuleTaskName.From("tenant_2.monthly-statement");

        Assert.Equal("billing.statement:v1", key.Value);
        Assert.Equal("billing.statement:v1", key.ToString());
        Assert.True(key == sameKey);
        Assert.False(key != sameKey);
        Assert.True(key.Equals((object)sameKey));
        Assert.False(key.Equals((object)otherKey));
        Assert.False(key.Equals((object)"billing.statement:v1"));
        Assert.NotEqual(key.GetHashCode(), otherKey.GetHashCode());
        Assert.Equal("tenant_1.monthly-statement", name.Value);
        Assert.Equal("tenant_1.monthly-statement", name.ToString());
        Assert.True(name == sameName);
        Assert.False(name != sameName);
        Assert.True(name.Equals((object)sameName));
        Assert.False(name.Equals((object)otherName));
        Assert.False(name.Equals((object)"tenant_1.monthly-statement"));
        Assert.NotEqual(name.GetHashCode(), otherName.GetHashCode());
        Assert.Equal(StringComparer.Ordinal.GetHashCode(string.Empty), default(MuleTaskKey).GetHashCode());
        Assert.Equal(StringComparer.Ordinal.GetHashCode(string.Empty), default(MuleTaskName).GetHashCode());
    }

    [Fact]
    public void ContextExposesExecutionIdentityAndTypedRequest()
    {
        using var services = new ServiceCollection().BuildServiceProvider();
        var occurrenceId = Ulid.NewUlid();
        var actionId = Ulid.NewUlid();
        var name = MuleTaskName.From("billing.statement");
        var key = MuleTaskKey.From("billing.statement.v1");
        var scheduled = DateTimeOffset.UtcNow;
        var request = new StatementRequest(Guid.NewGuid());
        var context = new MuleTaskContext<StatementRequest>(
            occurrenceId, name, key, services, scheduled, actionId, request);

        Assert.Equal(occurrenceId, context.OccurrenceId);
        Assert.Equal(actionId, context.ActionId);
        Assert.Equal(name, context.Name);
        Assert.Equal(key, context.TaskKey);
        Assert.Same(services, context.Services);
        Assert.Equal(scheduled, context.ScheduledOnUtc);
        Assert.Same(request, context.Request);
    }

    [Fact]
    public void ContextRejectsInvalidConstructorArguments()
    {
        using var services = new ServiceCollection().BuildServiceProvider();
        var name = MuleTaskName.From("task");
        var key = MuleTaskKey.From("task.v1");
        var actionId = Ulid.NewUlid();

        Assert.Throws<ArgumentException>(() => new MuleTaskContext(Ulid.Empty, name, key, services, default, actionId));
        Assert.Throws<ArgumentException>(() => new MuleTaskContext(Ulid.NewUlid(), default, key, services, default, actionId));
        Assert.Throws<ArgumentException>(() => new MuleTaskContext(Ulid.NewUlid(), name, default, services, default, actionId));
        Assert.Throws<ArgumentNullException>(() => new MuleTaskContext(Ulid.NewUlid(), name, key, null, default, actionId));
    }

    [Fact]
    public void OptionsAndAttributeExposeProductionDefaults()
    {
        var enqueue = new MuleTaskEnqueueOptions();
        var schedule = new MuleTaskScheduleOptions();
        var attribute = new MuleScheduleAttribute("0 2 * * *");

        Assert.Null(enqueue.ExecuteOnUtc);
        Assert.Equal(MuleSettings.DefaultLane, enqueue.Lane);
        Assert.Equal(1, enqueue.RequestVersion);
        Assert.Empty(enqueue.Metadata);
        Assert.True(schedule.Enabled);
        Assert.Equal("UTC", schedule.TimeZone);
        Assert.Equal(MuleMisfirePolicy.RunOnce, schedule.Misfire);
        Assert.Equal(MuleOverlapPolicy.Queue, schedule.Overlap);
        Assert.Equal(100, schedule.MaxCatchUpOccurrences);
        Assert.Equal(TimeSpan.FromDays(7), schedule.MaxMisfireLookback);
        Assert.Equal("0 2 * * *", attribute.Cron);
        Assert.True(attribute.Enabled);
        Assert.Equal(MuleSettings.DefaultLane, attribute.Lane);

        var enqueueContext = new MuleTaskEnqueueFilterContext(
            MuleTaskKey.From("tests.enqueue-context.v1"),
            MuleTaskName.From("enqueue-context"),
            enqueue);
        var scheduleContext = new MuleTaskScheduleFilterContext(
            MuleTaskKey.From("tests.schedule-context.v1"),
            MuleTaskName.From("schedule-context"),
            schedule);
        Assert.Equal(enqueueContext, enqueueContext with { });
        Assert.Equal(scheduleContext, scheduleContext with { });

        var schedulingEvent = new MuleSchedulingEvent(
            MuleSchedulingEventKind.ScheduleChanged,
            DateTimeOffset.UtcNow,
            ScheduleName: MuleTaskName.From("event"));
        Assert.Equal(schedulingEvent, schedulingEvent with { });
        Assert.Equal(schedulingEvent.OccurredOnUtc, (schedulingEvent with { }).OccurredOnUtc);
        Assert.Equal(enqueueContext.TaskKey, enqueueContext.TaskKey);
        Assert.Equal(enqueueContext.Name, enqueueContext.Name);
        Assert.Equal(scheduleContext.TaskKey, scheduleContext.TaskKey);
        Assert.Equal(scheduleContext.Name, scheduleContext.Name);
    }

    private sealed record StatementRequest(Guid TenantId);
}
