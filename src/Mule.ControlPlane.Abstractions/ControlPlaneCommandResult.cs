namespace Mule.ControlPlane;

public sealed record ControlPlaneCommandResult
{
    public required Ulid CommandId { get; init; }

    public required ControlPlaneCommandStatus Status { get; init; }

    public required ControlPlaneAgentIdentity Agent { get; init; }

    public DateTimeOffset OccurredOnUtc { get; init; }

    public string ErrorCode { get; init; }

    public string Message { get; init; }

    public byte[] Payload { get; init; } = Array.Empty<byte>();

    public Ulid DispatchToken { get; init; }
}
