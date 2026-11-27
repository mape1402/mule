namespace Mule.Scheduling;

public class MuleTaskContext
{
    public MuleTaskContext(
        Ulid occurrenceId,
        MuleTaskName name,
        MuleTaskKey taskKey,
        IServiceProvider services,
        DateTimeOffset scheduledOnUtc,
        Ulid actionId)
    {
        if (occurrenceId == Ulid.Empty) throw new ArgumentException("Occurrence id is required.", nameof(occurrenceId));
        if (string.IsNullOrWhiteSpace(name.Value)) throw new ArgumentException("Task name is required.", nameof(name));
        if (string.IsNullOrWhiteSpace(taskKey.Value)) throw new ArgumentException("Task key is required.", nameof(taskKey));
        Services = services ?? throw new ArgumentNullException(nameof(services));
        OccurrenceId = occurrenceId;
        Name = name;
        TaskKey = taskKey;
        ScheduledOnUtc = scheduledOnUtc;
        ActionId = actionId;
    }

    public Ulid OccurrenceId { get; }

    public MuleTaskName Name { get; }

    public MuleTaskKey TaskKey { get; }

    public IServiceProvider Services { get; }

    public DateTimeOffset ScheduledOnUtc { get; }

    public Ulid ActionId { get; }
}

public sealed class MuleTaskContext<TRequest> : MuleTaskContext
{
    public MuleTaskContext(
        Ulid occurrenceId,
        MuleTaskName name,
        MuleTaskKey taskKey,
        IServiceProvider services,
        DateTimeOffset scheduledOnUtc,
        Ulid actionId,
        TRequest request)
        : base(occurrenceId, name, taskKey, services, scheduledOnUtc, actionId)
        => Request = request;

    public TRequest Request { get; }
}
