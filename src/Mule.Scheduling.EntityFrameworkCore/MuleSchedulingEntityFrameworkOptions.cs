namespace Mule.Scheduling.EntityFrameworkCore;

using Microsoft.EntityFrameworkCore.Metadata.Builders;

public sealed class MuleSchedulingEntityFrameworkOptions
{
    private readonly List<Action<EntityTypeBuilder<MuleSchedule>>> _scheduleConfigurations = [];
    private readonly List<Action<EntityTypeBuilder<MuleTaskOccurrence>>> _occurrenceConfigurations = [];

    internal IReadOnlyCollection<Action<EntityTypeBuilder<MuleSchedule>>> ScheduleConfigurations => _scheduleConfigurations;
    internal IReadOnlyCollection<Action<EntityTypeBuilder<MuleTaskOccurrence>>> OccurrenceConfigurations => _occurrenceConfigurations;

    public MuleSchedulingEntityFrameworkOptions ConfigureSchedules(Action<EntityTypeBuilder<MuleSchedule>> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        _scheduleConfigurations.Add(configure);
        return this;
    }

    public MuleSchedulingEntityFrameworkOptions ConfigureOccurrences(Action<EntityTypeBuilder<MuleTaskOccurrence>> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        _occurrenceConfigurations.Add(configure);
        return this;
    }
}
