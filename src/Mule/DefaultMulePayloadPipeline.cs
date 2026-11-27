namespace Mule;

internal sealed class DefaultMulePayloadPipeline : IMulePayloadPipeline
{
    private readonly IMuleSerializer _serializer;

    public DefaultMulePayloadPipeline(IMuleSerializer serializer)
        => _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));

    public ValueTask<MuleSerializedPayload> SerializeAsync(
        ActionKey actionKey,
        object payload,
        int requestedVersion = 0,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(payload);
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult(new MuleSerializedPayload(
            _serializer.Serialize(payload),
            payload.GetType().AssemblyQualifiedName,
            Math.Max(1, requestedVersion)));
    }

    public ValueTask<object> DeserializeAsync(
        DurableAction action,
        Type payloadType,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(action);
        ArgumentNullException.ThrowIfNull(payloadType);
        cancellationToken.ThrowIfCancellationRequested();
        var storedPayloadType = Type.GetType(action.PayloadType, throwOnError: true);
        if (!payloadType.IsAssignableFrom(storedPayloadType))
            throw new InvalidOperationException(
                $"Mule action '{action.Key}' expects payload type '{payloadType.FullName}' but received '{storedPayloadType.FullName}'.");
        return ValueTask.FromResult(_serializer.Deserialize(action.Payload, payloadType));
    }
}
