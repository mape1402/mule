namespace Mule.ControlPlane;

public sealed record ControlPlaneEventEnvelope
{
    public const int CurrentContractVersion = 1;

    public required Ulid EventId { get; init; }

    public int ContractVersion { get; init; } = CurrentContractVersion;

    public required ControlPlaneAgentIdentity Agent { get; init; }

    public long Sequence { get; init; }

    public required ControlPlaneEventKind Kind { get; init; }

    public required ContractType PayloadType { get; init; }

    public int PayloadVersion { get; init; } = 1;

    public byte[] Payload { get; init; } = Array.Empty<byte>();

    public DateTimeOffset OccurredOnUtc { get; init; }

    public Ulid ActionId { get; init; }

    public ActionKey ActionKey { get; init; }

    public string Lane { get; init; }

    public string CorrelationId { get; init; }

    public IReadOnlyDictionary<string, string> Metadata { get; init; } = new Dictionary<string, string>();
}
