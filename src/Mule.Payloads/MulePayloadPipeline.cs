namespace Mule.Payloads;

using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

internal sealed class MulePayloadPipeline : IMulePayloadPipeline
{
    private const string Prefix = "mule-payload:v1:";
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private readonly IMuleSerializer _serializer;
    private readonly MulePayloadRegistry _registry;
    private readonly IMulePayloadStore _store;
    private readonly IMulePayloadProtector _protector;

    public MulePayloadPipeline(
        IMuleSerializer serializer,
        MulePayloadRegistry registry,
        IMulePayloadStore store = null,
        IMulePayloadProtector protector = null)
    {
        _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        _registry = registry ?? throw new ArgumentNullException(nameof(registry));
        _store = store;
        _protector = protector;
    }

    public async ValueTask<MuleSerializedPayload> SerializeAsync(
        ActionKey actionKey,
        object payload,
        int requestedVersion = 0,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(payload);
        cancellationToken.ThrowIfCancellationRequested();

        var hasSchema = _registry.TryGet(actionKey, out var schema);
        if (hasSchema && !schema.PayloadType.IsInstanceOfType(payload))
            throw new InvalidOperationException(
                $"Payload schema '{actionKey}' expects '{schema.PayloadType.FullName}' but received '{payload.GetType().FullName}'.");

        var version = hasSchema ? schema.CurrentVersion : Math.Max(1, requestedVersion);
        if (hasSchema && requestedVersion > 0 && requestedVersion != version)
            throw new InvalidOperationException(
                $"Payload schema '{actionKey}' writes version {version}; version {requestedVersion} cannot be requested.");

        var contract = hasSchema ? schema.Contract : payload.GetType().AssemblyQualifiedName;
        var plain = Encoding.UTF8.GetBytes(_serializer.Serialize(payload));
        var hash = Convert.ToHexString(SHA256.HashData(plain)).ToLowerInvariant();
        var stored = (ReadOnlyMemory<byte>)plain;
        string keyId = null;
        var context = new MulePayloadProtectionContext(actionKey, contract, version);
        if (_protector != null)
        {
            var protectedPayload = await _protector.ProtectAsync(context, stored, cancellationToken);
            if (protectedPayload == null || string.IsNullOrWhiteSpace(protectedPayload.KeyId))
                throw new InvalidOperationException("The payload protector returned an invalid result.");
            keyId = protectedPayload.KeyId;
            stored = protectedPayload.Content;
        }

        string reference = null;
        string inline = null;
        if (_store != null
            && _registry.ExternalizationThresholdBytes > 0
            && stored.Length >= _registry.ExternalizationThresholdBytes)
        {
            reference = await _store.WriteAsync(
                new MulePayloadStoreWriteRequest(actionKey, contract, version, stored),
                cancellationToken);
            if (string.IsNullOrWhiteSpace(reference))
                throw new InvalidOperationException("The payload store returned an empty reference.");
        }
        else
        {
            inline = Convert.ToBase64String(stored.Span);
        }

        var envelope = new MulePayloadEnvelope(1, contract, version, hash, keyId, reference, inline);
        return new(
            Prefix + Convert.ToBase64String(JsonSerializer.SerializeToUtf8Bytes(envelope, Json)),
            contract,
            version);
    }

    public async ValueTask<object> DeserializeAsync(
        DurableAction action,
        Type payloadType,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(action);
        ArgumentNullException.ThrowIfNull(payloadType);
        cancellationToken.ThrowIfCancellationRequested();

        var hasSchema = _registry.TryGet(action.Key, out var schema);
        if (hasSchema && schema.PayloadType != payloadType)
            throw new InvalidOperationException(
                $"Payload schema '{action.Key}' is registered for '{schema.PayloadType.FullName}', not '{payloadType.FullName}'.");

        var version = Math.Max(1, action.PayloadVersion);
        var contract = action.PayloadType;
        ReadOnlyMemory<byte> plain;
        var enveloped = action.Payload.StartsWith(Prefix, StringComparison.Ordinal);
        if (!enveloped)
        {
            plain = Encoding.UTF8.GetBytes(action.Payload);
        }
        else
        {
            var envelope = ReadEnvelope(action.Payload);
            if (envelope.Format != 1)
                throw new InvalidOperationException($"Payload envelope format {envelope.Format} is not supported.");
            version = envelope.Version;
            contract = envelope.Contract;
            var stored = await ReadStoredPayloadAsync(envelope, cancellationToken);
            if (envelope.KeyId != null)
            {
                if (_protector == null)
                    throw new InvalidOperationException("The durable payload is protected but no payload protector is registered.");
                stored = await _protector.UnprotectAsync(
                    new MulePayloadProtectionContext(action.Key, contract, version),
                    envelope.KeyId,
                    stored,
                    cancellationToken);
            }
            plain = stored;
            ValidateHash(envelope.Hash, plain.Span);
        }

        if (version < 1)
            throw new InvalidOperationException("Payload versions must be greater than zero.");
        if (enveloped && string.IsNullOrWhiteSpace(contract))
            throw new InvalidOperationException("The payload envelope does not contain a contract.");
        if (hasSchema && enveloped && !string.Equals(contract, schema.Contract, StringComparison.Ordinal))
            throw new InvalidOperationException(
                $"Payload '{action.Key}' uses contract '{contract}' but '{schema.Contract}' is registered.");

        if (hasSchema)
            plain = Upcast(action.Key, schema, version, plain);

        return _serializer.Deserialize(Encoding.UTF8.GetString(plain.Span), payloadType);
    }

    private async ValueTask<ReadOnlyMemory<byte>> ReadStoredPayloadAsync(
        MulePayloadEnvelope envelope,
        CancellationToken cancellationToken)
    {
        if (envelope.Reference != null)
        {
            if (envelope.Inline != null)
                throw new InvalidOperationException("A payload envelope cannot contain both inline content and a store reference.");
            if (_store == null)
                throw new InvalidOperationException("The durable payload is external but no payload store is registered.");
            return await _store.ReadAsync(envelope.Reference, cancellationToken);
        }

        if (envelope.Inline == null)
            throw new InvalidOperationException("The payload envelope does not contain content.");
        return Convert.FromBase64String(envelope.Inline);
    }

    private static MulePayloadEnvelope ReadEnvelope(string payload)
    {
        try
        {
            var bytes = Convert.FromBase64String(payload[Prefix.Length..]);
            return JsonSerializer.Deserialize<MulePayloadEnvelope>(bytes, Json)
                ?? throw new InvalidOperationException("The payload envelope is empty.");
        }
        catch (Exception exception) when (exception is FormatException or JsonException)
        {
            throw new InvalidOperationException("The payload envelope is malformed.", exception);
        }
    }

    private static ReadOnlyMemory<byte> Upcast(
        ActionKey actionKey,
        MulePayloadSchema schema,
        int version,
        ReadOnlyMemory<byte> payload)
    {
        if (version > schema.CurrentVersion)
            throw new InvalidOperationException(
                $"Payload '{actionKey}' version {version} is newer than supported version {schema.CurrentVersion}.");
        if (version == schema.CurrentVersion)
            return payload;

        JsonNode document;
        try
        {
            document = JsonNode.Parse(payload.Span)
                ?? throw new InvalidOperationException("The payload document is empty.");
        }
        catch (JsonException exception)
        {
            throw new InvalidOperationException("The payload document is malformed.", exception);
        }

        while (version < schema.CurrentVersion)
        {
            if (!schema.Upcasters.TryGetValue(version, out var upcaster))
                throw new InvalidOperationException(
                    $"Payload '{actionKey}' has no upcaster from version {version} to {version + 1}.");
            document = upcaster(document)
                ?? throw new InvalidOperationException($"Payload upcaster from version {version} returned null.");
            version++;
        }

        return JsonSerializer.SerializeToUtf8Bytes(document, Json);
    }

    private static void ValidateHash(string expected, ReadOnlySpan<byte> payload)
    {
        if (string.IsNullOrWhiteSpace(expected))
            throw new InvalidOperationException("The payload envelope does not contain an integrity hash.");
        byte[] expectedBytes;
        try
        {
            expectedBytes = Convert.FromHexString(expected);
        }
        catch (FormatException exception)
        {
            throw new InvalidOperationException("The payload integrity hash is malformed.", exception);
        }

        var actual = SHA256.HashData(payload);
        if (!CryptographicOperations.FixedTimeEquals(expectedBytes, actual))
            throw new InvalidOperationException("The durable payload failed integrity validation.");
    }

    private sealed record MulePayloadEnvelope(
        int Format,
        string Contract,
        int Version,
        string Hash,
        string KeyId,
        string Reference,
        string Inline);
}
