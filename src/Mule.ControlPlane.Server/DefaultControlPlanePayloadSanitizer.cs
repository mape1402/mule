namespace Mule.ControlPlane.Server;

internal sealed class DefaultControlPlanePayloadSanitizer : IControlPlanePayloadSanitizer
{
    private const int MaximumPayloadBytes = 1024 * 1024;

    public ValueTask<byte[]> SanitizeAsync(
        ContractType payloadType,
        ReadOnlyMemory<byte> payload,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (payload.Length > MaximumPayloadBytes)
            throw new InvalidOperationException("Control Plane payloads cannot exceed 1 MB.");

        return ValueTask.FromResult(payload.ToArray());
    }
}
