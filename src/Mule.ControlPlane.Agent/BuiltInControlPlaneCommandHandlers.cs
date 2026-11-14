namespace Mule.ControlPlane.Agent;

using System.Text.Json;

internal sealed class CancelActionControlPlaneCommandHandler : IControlPlaneCommandHandler
{
    private readonly IMuleCancellationService _cancellation;

    public CancelActionControlPlaneCommandHandler(IMuleCancellationService cancellation)
        => _cancellation = cancellation;

    public ControlPlaneCommandKind Kind => ControlPlaneCommandKind.CancelAction;

    public async ValueTask<ControlPlaneCommandExecutionResult> ExecuteAsync(
        ControlPlaneCommandEnvelope command,
        CancellationToken cancellationToken = default)
    {
        var payload = JsonSerializer.Deserialize<CancelActionCommand>(command.Payload)
            ?? throw new InvalidOperationException("The cancellation payload is invalid.");
        var result = await _cancellation.CancelAsync(payload.ActionId, cancellationToken);
        return result.IsCancelled
            ? ControlPlaneCommandExecutionResult.Completed(result.Outcome.ToString())
            : ControlPlaneCommandExecutionResult.Rejected(result.Outcome.ToString(), result.Outcome.ToString());
    }
}

internal sealed class ReplayActionControlPlaneCommandHandler : IControlPlaneCommandHandler
{
    private readonly IMuleReplayService _replay;

    public ReplayActionControlPlaneCommandHandler(IMuleReplayService replay)
        => _replay = replay;

    public ControlPlaneCommandKind Kind => ControlPlaneCommandKind.ReplayAction;

    public async ValueTask<ControlPlaneCommandExecutionResult> ExecuteAsync(
        ControlPlaneCommandEnvelope command,
        CancellationToken cancellationToken = default)
    {
        var payload = JsonSerializer.Deserialize<ReplayActionCommand>(command.Payload)
            ?? throw new InvalidOperationException("The replay payload is invalid.");
        var result = await _replay.ReplayAsync(payload.ActionId, new MuleReplayRequest
        {
            RequestId = payload.RequestId,
            RequestedBy = payload.RequestedBy,
            Reason = payload.Reason,
            ScheduleOnUtc = payload.ScheduleOnUtc,
            AllowParallelReplay = payload.AllowParallelReplay
        }, cancellationToken);
        return result.Outcome is MuleReplayOutcome.Scheduled or MuleReplayOutcome.AlreadyScheduled
            ? ControlPlaneCommandExecutionResult.Completed(result.Outcome.ToString())
            : ControlPlaneCommandExecutionResult.Rejected(result.Outcome.ToString(), result.Outcome.ToString());
    }
}
