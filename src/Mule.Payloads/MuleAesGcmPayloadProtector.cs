namespace Mule.Payloads;

using System.Security.Cryptography;
using System.Text;

public sealed class MuleAesGcmPayloadProtector : IMulePayloadProtector
{
    private const int NonceSize = 12;
    private const int TagSize = 16;
    private readonly string _currentKeyId;
    private readonly IReadOnlyDictionary<string, byte[]> _keys;

    public MuleAesGcmPayloadProtector(
        string currentKeyId,
        byte[] currentKey,
        IReadOnlyDictionary<string, byte[]> previousKeys = null)
    {
        if (string.IsNullOrWhiteSpace(currentKeyId))
            throw new ArgumentException("A key identifier is required.", nameof(currentKeyId));
        ValidateKey(currentKey, nameof(currentKey));
        var keys = previousKeys == null
            ? new Dictionary<string, byte[]>(StringComparer.Ordinal)
            : new Dictionary<string, byte[]>(previousKeys, StringComparer.Ordinal);
        foreach (var pair in keys)
        {
            if (string.IsNullOrWhiteSpace(pair.Key))
                throw new ArgumentException("Previous key identifiers cannot be empty.", nameof(previousKeys));
            ValidateKey(pair.Value, nameof(previousKeys));
        }
        keys[currentKeyId] = currentKey.ToArray();
        _currentKeyId = currentKeyId;
        _keys = keys;
    }

    public ValueTask<MuleProtectedPayload> ProtectAsync(
        MulePayloadProtectionContext context,
        ReadOnlyMemory<byte> content,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        cancellationToken.ThrowIfCancellationRequested();
        var nonce = RandomNumberGenerator.GetBytes(NonceSize);
        var result = new byte[NonceSize + TagSize + content.Length];
        nonce.CopyTo(result, 0);
        using var aes = new AesGcm(_keys[_currentKeyId], TagSize);
        aes.Encrypt(
            nonce,
            content.Span,
            result.AsSpan(NonceSize + TagSize),
            result.AsSpan(NonceSize, TagSize),
            AssociatedData(context));
        return ValueTask.FromResult(new MuleProtectedPayload(_currentKeyId, result));
    }

    public ValueTask<ReadOnlyMemory<byte>> UnprotectAsync(
        MulePayloadProtectionContext context,
        string keyId,
        ReadOnlyMemory<byte> content,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        if (string.IsNullOrWhiteSpace(keyId))
            throw new ArgumentException("A key identifier is required.", nameof(keyId));
        cancellationToken.ThrowIfCancellationRequested();
        if (!_keys.TryGetValue(keyId, out var key))
            throw new KeyNotFoundException($"Payload protection key '{keyId}' is not available.");
        if (content.Length < NonceSize + TagSize)
            throw new InvalidOperationException("The protected payload is truncated.");

        var plain = new byte[content.Length - NonceSize - TagSize];
        using var aes = new AesGcm(key, TagSize);
        aes.Decrypt(
            content.Span[..NonceSize],
            content.Span[(NonceSize + TagSize)..],
            content.Span.Slice(NonceSize, TagSize),
            plain,
            AssociatedData(context));
        return ValueTask.FromResult<ReadOnlyMemory<byte>>(plain);
    }

    private static byte[] AssociatedData(MulePayloadProtectionContext context)
        => Encoding.UTF8.GetBytes($"{context.ActionKey.Value}\n{context.Contract}\n{context.Version}");

    private static void ValidateKey(byte[] key, string parameter)
    {
        if (key == null || key.Length is not (16 or 24 or 32))
            throw new ArgumentException("AES keys must contain 16, 24, or 32 bytes.", parameter);
    }
}
