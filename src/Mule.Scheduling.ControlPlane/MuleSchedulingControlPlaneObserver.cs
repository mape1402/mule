namespace Mule.Scheduling.ControlPlane;

using System.Text.Json;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Agent;

internal sealed class MuleSchedulingControlPlaneObserver : IMuleSchedulingObserver
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private readonly IControlPlaneJournal _journal;
    private readonly ControlPlaneAgentIdentity _identity;

    public MuleSchedulingControlPlaneObserver(
        IControlPlaneJournal journal,
        IOptions<MuleControlPlaneAgentOptions> options)
    {
        _journal = journal ?? throw new ArgumentNullException(nameof(journal));
        _identity = options?.Value.Identity ?? throw new InvalidOperationException("A Control Plane agent identity is required.");
    }

    public async ValueTask OnEventAsync(MuleSchedulingEvent schedulingEvent, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(schedulingEvent);
        var (type, payload) = schedulingEvent.Kind switch
        {
            MuleSchedulingEventKind.ScheduleChanged => (
                MuleSchedulingControlPlaneContracts.ScheduleChanged,
                JsonSerializer.SerializeToUtf8Bytes(ToPayload(schedulingEvent.Schedule), Json)),
            MuleSchedulingEventKind.ScheduleDeleted => (
                MuleSchedulingControlPlaneContracts.ScheduleDeleted,
                JsonSerializer.SerializeToUtf8Bytes(new MuleSchedulingScheduleCommand(schedulingEvent.ScheduleName!.Value.Value), Json)),
            MuleSchedulingEventKind.OccurrenceChanged => (
                MuleSchedulingControlPlaneContracts.OccurrenceChanged,
                JsonSerializer.SerializeToUtf8Bytes(ToPayload(schedulingEvent.Occurrence), Json)),
            _ => throw new ArgumentOutOfRangeException(nameof(schedulingEvent))
        };
        await _journal.AppendAsync(new ControlPlaneEventEnvelope
        {
            EventId = Ulid.NewUlid(),
            Agent = _identity,
            Kind = ControlPlaneEventKind.Extension,
            PayloadType = type,
            Payload = payload,
            OccurredOnUtc = schedulingEvent.OccurredOnUtc,
            Lane = schedulingEvent.Occurrence?.Lane ?? schedulingEvent.Schedule?.Lane
        }, cancellationToken);
    }

    private static MuleSchedulingSchedulePayload ToPayload(MuleSchedule value)
    {
        ArgumentNullException.ThrowIfNull(value);
        return new(
            value.Id.ToString(), value.Name.Value, value.TaskKey.Value, value.Cron, value.CronFormat,
            value.TimeZone, value.Lane, value.Misfire, value.Overlap, value.Status, value.Revision,
            value.Occurrences, value.NextOccurrenceOnUtc, value.CreatedOnUtc, value.UpdatedOnUtc);
    }

    private static MuleSchedulingOccurrencePayload ToPayload(MuleTaskOccurrence value)
    {
        ArgumentNullException.ThrowIfNull(value);
        return new(
            value.Id.ToString(),
            value.ScheduleId is { } scheduleId ? scheduleId.ToString() : null,
            value.Name.Value, value.TaskKey.Value,
            value.Source, value.Status, value.ScheduledOnUtc, value.NotBeforeUtc, value.Lane,
            value.CorrelationId, value.ActionId?.ToString(), value.MaterializationAttempts, value.LastError,
            value.CreatedOnUtc, value.UpdatedOnUtc, value.CompletedOnUtc);
    }
}
