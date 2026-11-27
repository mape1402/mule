namespace Mule.Scheduling.ControlPlane;

using System.Text.Json;

internal abstract class MuleSchedulingCommandHandler : IControlPlaneCommandHandler
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    protected readonly IMuleScheduleManager Schedules;

    protected MuleSchedulingCommandHandler(IMuleScheduleManager schedules)
        => Schedules = schedules ?? throw new ArgumentNullException(nameof(schedules));

    public ControlPlaneCommandKind Kind => ControlPlaneCommandKind.Extension;
    public abstract ContractType CommandType { get; }

    public async ValueTask<ControlPlaneCommandExecutionResult> ExecuteAsync(
        ControlPlaneCommandEnvelope command,
        CancellationToken cancellationToken = default)
    {
        MuleSchedulingScheduleCommand request;
        try
        {
            request = JsonSerializer.Deserialize<MuleSchedulingScheduleCommand>(command.Payload, Json);
        }
        catch (JsonException)
        {
            return ControlPlaneCommandExecutionResult.Rejected("invalid_schedule", "A schedule name is required.");
        }
        if (request == null || string.IsNullOrWhiteSpace(request.Name))
            return ControlPlaneCommandExecutionResult.Rejected("invalid_schedule", "A schedule name is required.");
        return await ExecuteAsync(MuleTaskName.From(request.Name), cancellationToken);
    }

    protected abstract ValueTask<ControlPlaneCommandExecutionResult> ExecuteAsync(
        MuleTaskName name,
        CancellationToken cancellationToken);

    protected static byte[] Serialize<T>(T value) => JsonSerializer.SerializeToUtf8Bytes(value, Json);
}

internal sealed class PauseMuleScheduleCommandHandler(IMuleScheduleManager schedules) : MuleSchedulingCommandHandler(schedules)
{
    public override ContractType CommandType => MuleSchedulingControlPlaneContracts.PauseSchedule;
    protected override async ValueTask<ControlPlaneCommandExecutionResult> ExecuteAsync(MuleTaskName name, CancellationToken cancellationToken)
    {
        var result = await Schedules.PauseAsync(name, cancellationToken);
        return ControlPlaneCommandExecutionResult.Completed("Schedule paused.", Serialize(result.Name.Value));
    }
}

internal sealed class ResumeMuleScheduleCommandHandler(IMuleScheduleManager schedules) : MuleSchedulingCommandHandler(schedules)
{
    public override ContractType CommandType => MuleSchedulingControlPlaneContracts.ResumeSchedule;
    protected override async ValueTask<ControlPlaneCommandExecutionResult> ExecuteAsync(MuleTaskName name, CancellationToken cancellationToken)
    {
        var result = await Schedules.ResumeAsync(name, cancellationToken);
        return ControlPlaneCommandExecutionResult.Completed("Schedule resumed.", Serialize(result.Name.Value));
    }
}

internal sealed class TriggerMuleScheduleCommandHandler(IMuleScheduleManager schedules) : MuleSchedulingCommandHandler(schedules)
{
    public override ContractType CommandType => MuleSchedulingControlPlaneContracts.TriggerSchedule;
    protected override async ValueTask<ControlPlaneCommandExecutionResult> ExecuteAsync(MuleTaskName name, CancellationToken cancellationToken)
    {
        var result = await Schedules.TriggerAsync(name, cancellationToken);
        return ControlPlaneCommandExecutionResult.Completed("Schedule triggered.", Serialize(result.OccurrenceId.ToString()));
    }
}

internal sealed class DeleteMuleScheduleCommandHandler(IMuleScheduleManager schedules) : MuleSchedulingCommandHandler(schedules)
{
    public override ContractType CommandType => MuleSchedulingControlPlaneContracts.DeleteSchedule;
    protected override async ValueTask<ControlPlaneCommandExecutionResult> ExecuteAsync(MuleTaskName name, CancellationToken cancellationToken)
        => await Schedules.DeleteAsync(name, cancellationToken)
            ? ControlPlaneCommandExecutionResult.Completed("Schedule deleted.")
            : ControlPlaneCommandExecutionResult.Rejected("schedule_not_found", "The schedule was not found.");
}
