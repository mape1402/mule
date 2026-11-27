namespace Mule.Scheduling;

public interface IMuleScheduleManager
{
    ValueTask<MuleSchedule> PauseAsync(MuleTaskName name, CancellationToken cancellationToken = default);

    ValueTask<MuleSchedule> ResumeAsync(MuleTaskName name, CancellationToken cancellationToken = default);

    ValueTask<MuleTaskReceipt> TriggerAsync(MuleTaskName name, CancellationToken cancellationToken = default);

    ValueTask<bool> DeleteAsync(MuleTaskName name, CancellationToken cancellationToken = default);
}
