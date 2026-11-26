namespace Mule.ControlPlane;

public sealed record ControlPlaneCommandEnvelope
{
    public const int CurrentContractVersion = 1;

    public required Ulid CommandId { get; init; }

    public int ContractVersion { get; init; } = CurrentContractVersion;

    public required ControlPlaneCommandKind Kind { get; init; }

    public required ServiceId ServiceId { get; init; }

    public required EnvironmentId Environment { get; init; }

    public InstanceId? TargetInstanceId { get; init; }

    public required ContractType PayloadType { get; init; }

    public int PayloadVersion { get; init; } = 1;

    public byte[] Payload { get; init; } = Array.Empty<byte>();

    public DateTimeOffset CreatedOnUtc { get; init; }

    public DateTimeOffset? ExpiresOnUtc { get; init; }

    public string RequestedBy { get; init; }

    public string Reason { get; init; }

    public Ulid DispatchToken { get; init; }
}
