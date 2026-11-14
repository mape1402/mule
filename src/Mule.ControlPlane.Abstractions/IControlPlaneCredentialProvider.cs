namespace Mule.ControlPlane;

public interface IControlPlaneCredentialProvider
{
    ValueTask<IReadOnlyDictionary<string, string>> GetHeadersAsync(CancellationToken cancellationToken = default);
}
