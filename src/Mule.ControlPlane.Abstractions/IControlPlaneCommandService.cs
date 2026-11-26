namespace Mule.ControlPlane;

public interface IControlPlaneCommandService
{
    ValueTask<ControlPlaneCommandEnvelope> ScheduleAsync(
        ControlPlaneCommandEnvelope command,
        CancellationToken cancellationToken = default);

    ValueTask<ControlPlaneCommandResult> GetResultAsync(
        Ulid commandId,
        CancellationToken cancellationToken = default);
}
