namespace Mule.Payloads;

using System.Collections.Concurrent;
using System.Security.Cryptography;

public sealed class InMemoryMulePayloadStore : IMulePayloadStore
{
    private readonly ConcurrentDictionary<string, byte[]> _payloads = new(StringComparer.Ordinal);

    public ValueTask<string> WriteAsync(
        MulePayloadStoreWriteRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        cancellationToken.ThrowIfCancellationRequested();
        var hash = Convert.ToHexString(SHA256.HashData(request.Content.Span)).ToLowerInvariant();
        var reference = $"mule/{request.ActionKey.Value}/{hash}";
        _payloads.TryAdd(reference, request.Content.ToArray());
        return ValueTask.FromResult(reference);
    }

    public ValueTask<ReadOnlyMemory<byte>> ReadAsync(
        string reference,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(reference))
            throw new ArgumentException("Payload reference must be provided.", nameof(reference));
        cancellationToken.ThrowIfCancellationRequested();
        if (!_payloads.TryGetValue(reference, out var payload))
            throw new KeyNotFoundException($"Payload '{reference}' was not found.");
        return ValueTask.FromResult<ReadOnlyMemory<byte>>(payload);
    }
}
