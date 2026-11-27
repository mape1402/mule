namespace Mule;

public interface IMulePayloadPipeline
{
    ValueTask<MuleSerializedPayload> SerializeAsync(
        ActionKey actionKey,
        object payload,
        int requestedVersion = 0,
        CancellationToken cancellationToken = default);

    ValueTask<object> DeserializeAsync(
        DurableAction action,
        Type payloadType,
        CancellationToken cancellationToken = default);
}

public sealed record MuleSerializedPayload(string Content, string Type, int Version);
