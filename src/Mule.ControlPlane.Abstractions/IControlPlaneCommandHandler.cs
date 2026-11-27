namespace Mule.ControlPlane;

public interface IControlPlaneCommandHandler
{
    ControlPlaneCommandKind Kind { get; }

    ContractType CommandType => default;

    bool CanHandle(ControlPlaneCommandEnvelope command)
        => command != null
           && command.Kind == Kind
           && (string.IsNullOrWhiteSpace(CommandType.Value) || command.PayloadType == CommandType);

    ValueTask<ControlPlaneCommandExecutionResult> ExecuteAsync(
        ControlPlaneCommandEnvelope command,
        CancellationToken cancellationToken = default);
}

public sealed record ControlPlaneCommandExecutionResult(
    ControlPlaneCommandStatus Status,
    string ErrorCode = null,
    string Message = null,
    byte[] Payload = null)
{
    public static ControlPlaneCommandExecutionResult Completed(string message = null, byte[] payload = null)
        => new(ControlPlaneCommandStatus.Completed, null, message, payload);

    public static ControlPlaneCommandExecutionResult Rejected(string errorCode, string message = null)
        => new(ControlPlaneCommandStatus.Rejected, errorCode, message);
}
