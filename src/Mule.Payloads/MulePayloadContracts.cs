namespace Mule.Payloads;

using System.Text.Json.Nodes;

public sealed record MulePayloadStoreWriteRequest(
    ActionKey ActionKey,
    string Contract,
    int Version,
    ReadOnlyMemory<byte> Content);

public interface IMulePayloadStore
{
    ValueTask<string> WriteAsync(
        MulePayloadStoreWriteRequest request,
        CancellationToken cancellationToken = default);

    ValueTask<ReadOnlyMemory<byte>> ReadAsync(
        string reference,
        CancellationToken cancellationToken = default);
}

public sealed record MulePayloadProtectionContext(
    ActionKey ActionKey,
    string Contract,
    int Version);

public sealed record MuleProtectedPayload(string KeyId, ReadOnlyMemory<byte> Content);

public interface IMulePayloadProtector
{
    ValueTask<MuleProtectedPayload> ProtectAsync(
        MulePayloadProtectionContext context,
        ReadOnlyMemory<byte> content,
        CancellationToken cancellationToken = default);

    ValueTask<ReadOnlyMemory<byte>> UnprotectAsync(
        MulePayloadProtectionContext context,
        string keyId,
        ReadOnlyMemory<byte> content,
        CancellationToken cancellationToken = default);
}

public interface IMulePayloadSchemaBuilder
{
    IMulePayloadSchemaBuilder CurrentVersion(int version);

    IMulePayloadSchemaBuilder Contract(string contract);

    IMulePayloadSchemaBuilder Upcast(int fromVersion, Func<JsonNode, JsonNode> upcaster);
}

public interface IMulePayloadsBuilder
{
    IMulePayloadsBuilder For<TPayload>(
        ActionKey actionKey,
        Action<IMulePayloadSchemaBuilder> configure = null);

    IMulePayloadsBuilder UseExternalStore<TStore>(int thresholdBytes = 64 * 1024)
        where TStore : class, IMulePayloadStore;

    IMulePayloadsBuilder UseExternalStore(
        Func<IServiceProvider, IMulePayloadStore> factory,
        int thresholdBytes = 64 * 1024);

    IMulePayloadsBuilder ProtectWith<TProtector>()
        where TProtector : class, IMulePayloadProtector;

    IMulePayloadsBuilder ProtectWith(
        Func<IServiceProvider, IMulePayloadProtector> factory);
}
