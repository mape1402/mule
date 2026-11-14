namespace Mule.ControlPlane;

public interface IControlPlanePayloadSanitizer
{
    ValueTask<byte[]> SanitizeAsync(
        ContractType payloadType,
        ReadOnlyMemory<byte> payload,
        CancellationToken cancellationToken = default);
}
