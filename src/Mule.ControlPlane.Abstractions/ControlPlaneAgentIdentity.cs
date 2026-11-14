namespace Mule.ControlPlane;

public sealed record ControlPlaneAgentIdentity
{
    public required ServiceId ServiceId { get; init; }

    public required InstanceId InstanceId { get; init; }

    public required EnvironmentId Environment { get; init; }

    public string ApplicationVersion { get; init; }

    public IReadOnlyCollection<string> Capabilities { get; init; } = Array.Empty<string>();
}
