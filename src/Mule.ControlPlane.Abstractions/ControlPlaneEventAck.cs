namespace Mule.ControlPlane;

public sealed record ControlPlaneEventAck
{
    public long ContiguousSequence { get; init; }

    public IReadOnlyCollection<Ulid> AcceptedEventIds { get; init; } = Array.Empty<Ulid>();

    public IReadOnlyCollection<Ulid> RejectedEventIds { get; init; } = Array.Empty<Ulid>();
}
