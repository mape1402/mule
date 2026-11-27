namespace Mule.Payloads.Tests;

using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Extensions.DependencyInjection;
using Mule.Configuration;

public sealed class MulePayloadPipelineTests
{
    private static readonly ActionKey Key = ActionKey.From("payments.capture.v1");

    [Fact]
    public async Task SchemaEvolvesLegacyPayloadAndWritesCurrentContract()
    {
        var registry = Registry(builder => builder.For<PaymentV2>(Key, schema => schema
            .CurrentVersion(2)
            .Contract("payments.capture")
            .Upcast(1, document =>
            {
                document["currency"] = "MXN";
                return document;
            })));
        var pipeline = Pipeline(registry);
        var legacy = Action("{\"orderId\":\"order-1\",\"amount\":42}", 1, typeof(PaymentV1).AssemblyQualifiedName);

        var evolved = Assert.IsType<PaymentV2>(await pipeline.DeserializeAsync(legacy, typeof(PaymentV2)));
        var serialized = await pipeline.SerializeAsync(Key, evolved);
        var roundTrip = Assert.IsType<PaymentV2>(await pipeline.DeserializeAsync(
            Action(serialized.Content, serialized.Version, serialized.Type), typeof(PaymentV2)));

        Assert.Equal(new PaymentV2("order-1", 42, "MXN"), evolved);
        Assert.Equal(evolved, roundTrip);
        Assert.Equal(2, serialized.Version);
        Assert.Equal("payments.capture", serialized.Type);
        Assert.StartsWith("mule-payload:v1:", serialized.Content, StringComparison.Ordinal);
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await pipeline.SerializeAsync(Key, evolved, 1));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await pipeline.SerializeAsync(Key, new PaymentV1("wrong", 1)));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await pipeline.DeserializeAsync(legacy, typeof(PaymentV1)));
    }

    [Fact]
    public async Task EvolutionRejectsUnsupportedMissingMalformedAndNullTransformations()
    {
        var missing = Pipeline(Registry(builder => builder.For<PaymentV2>(Key, schema => schema.CurrentVersion(2))));
        var malformed = Action("not-json", 1, "legacy");
        var empty = Action("null", 1, "legacy");
        var future = Action("{}", 3, "future");

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await missing.DeserializeAsync(Action("{}", 1, "legacy"), typeof(PaymentV2)));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await missing.DeserializeAsync(future, typeof(PaymentV2)));

        var identity = Pipeline(Registry(builder => builder.For<PaymentV2>(Key, schema => schema
            .CurrentVersion(2).Upcast(1, document => document))));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await identity.DeserializeAsync(malformed, typeof(PaymentV2)));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await identity.DeserializeAsync(empty, typeof(PaymentV2)));

        var nullUpcaster = Pipeline(Registry(builder => builder.For<PaymentV2>(Key, schema => schema
            .CurrentVersion(2).Upcast(1, _ => null))));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await nullUpcaster.DeserializeAsync(Action("{}", 1, "legacy"), typeof(PaymentV2)));
    }

    [Fact]
    public async Task ExternalProtectedPayloadRoundTripsAndSupportsKeyRotation()
    {
        var store = new RecordingStore();
        var oldKey = Enumerable.Range(1, 32).Select(value => (byte)value).ToArray();
        var newKey = Enumerable.Range(33, 32).Select(value => (byte)value).ToArray();
        var writer = Pipeline(Registry(threshold: 1), store, new MuleAesGcmPayloadProtector("old", oldKey));
        var value = new PaymentV2("order-2", 125, "USD");

        var serialized = await writer.SerializeAsync(Key, value, 4);
        var reader = Pipeline(Registry(threshold: 1), store,
            new MuleAesGcmPayloadProtector("new", newKey, new Dictionary<string, byte[]> { ["old"] = oldKey }));
        var restored = await reader.DeserializeAsync(
            Action(serialized.Content, serialized.Version, serialized.Type), typeof(PaymentV2));

        Assert.Equal(value, restored);
        Assert.Equal(4, serialized.Version);
        Assert.Single(store.Payloads);
        Assert.DoesNotContain("order-2", serialized.Content, StringComparison.Ordinal);
    }

    [Fact]
    public async Task EnvelopeRejectsMissingInfrastructureInvalidShapesAndCorruption()
    {
        var store = new RecordingStore();
        var external = Pipeline(Registry(threshold: 1), store);
        var serialized = await external.SerializeAsync(Key, new PaymentV1("order-3", 25));
        var action = Action(serialized.Content, serialized.Version, serialized.Type);
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await Pipeline(Registry()).DeserializeAsync(action, typeof(PaymentV1)));

        store.Corrupt();
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await external.DeserializeAsync(action, typeof(PaymentV1)));

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await Pipeline(Registry()).DeserializeAsync(Action(Envelope(format: 2), 1, "contract"), typeof(PaymentV1)));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await Pipeline(Registry()).DeserializeAsync(Action(Envelope(reference: "ref", inline: "e30="), 1, "contract"), typeof(PaymentV1)));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await Pipeline(Registry()).DeserializeAsync(Action(Envelope(inline: null), 1, "contract"), typeof(PaymentV1)));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await Pipeline(Registry()).DeserializeAsync(Action(Envelope(keyId: "key"), 1, "contract"), typeof(PaymentV1)));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await Pipeline(Registry()).DeserializeAsync(Action("mule-payload:v1:not-base64", 1, "contract"), typeof(PaymentV1)));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await Pipeline(Registry()).DeserializeAsync(Action(Prefixed("null"), 1, "contract"), typeof(PaymentV1)));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await Pipeline(Registry()).DeserializeAsync(Action(Envelope(hash: null), 1, "contract"), typeof(PaymentV1)));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await Pipeline(Registry()).DeserializeAsync(Action(Envelope(hash: "xyz"), 1, "contract"), typeof(PaymentV1)));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await Pipeline(Registry()).DeserializeAsync(Action(Envelope(version: 0), 1, "contract"), typeof(PaymentV1)));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await Pipeline(Registry()).DeserializeAsync(Action(Envelope(contract: null), 1, "contract"), typeof(PaymentV1)));
        var schemaPipeline = Pipeline(Registry(builder => builder.For<PaymentV1>(Key, schema => schema.Contract("expected"))));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await schemaPipeline.DeserializeAsync(Action(Envelope(contract: "other"), 1, "other"), typeof(PaymentV1)));
    }

    [Fact]
    public async Task PipelineGuardsDependenciesCancellationAndProviderResults()
    {
        var registry = Registry();
        var serializer = new JsonMuleSerializer();
        Assert.Throws<ArgumentNullException>(() => new MulePayloadPipeline(null, registry));
        Assert.Throws<ArgumentNullException>(() => new MulePayloadPipeline(serializer, null));
        var pipeline = Pipeline(registry);
        var value = new PaymentV1("order", 1);
        var serialized = await pipeline.SerializeAsync(Key, value, -1);
        var action = Action(serialized.Content, serialized.Version, serialized.Type);

        await Assert.ThrowsAsync<ArgumentNullException>(async () => await pipeline.SerializeAsync(Key, null));
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await pipeline.DeserializeAsync(null, typeof(PaymentV1)));
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await pipeline.DeserializeAsync(action, null));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await pipeline.SerializeAsync(Key, value, cancellationToken: new CancellationToken(true)));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await pipeline.DeserializeAsync(action, typeof(PaymentV1), new CancellationToken(true)));

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await Pipeline(registry, protector: new InvalidProtector(returnNull: true)).SerializeAsync(Key, value));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await Pipeline(registry, protector: new InvalidProtector(returnNull: false)).SerializeAsync(Key, value));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await Pipeline(Registry(threshold: 1), new EmptyReferenceStore()).SerializeAsync(Key, value));
    }

    [Fact]
    public async Task AesProtectorValidatesKeysContextAndCiphertext()
    {
        var key = new byte[32];
        RandomNumberGenerator.Fill(key);
        var protector = new MuleAesGcmPayloadProtector("current", key);
        var context = new MulePayloadProtectionContext(Key, "contract", 1);
        var protectedPayload = await protector.ProtectAsync(context, "secret"u8.ToArray());
        var plain = await protector.UnprotectAsync(context, protectedPayload.KeyId, protectedPayload.Content);

        Assert.Equal("secret", Encoding.UTF8.GetString(plain.Span));
        Assert.Throws<ArgumentException>(() => new MuleAesGcmPayloadProtector(" ", key));
        Assert.Throws<ArgumentException>(() => new MuleAesGcmPayloadProtector("key", new byte[5]));
        Assert.Throws<ArgumentException>(() => new MuleAesGcmPayloadProtector("key", key,
            new Dictionary<string, byte[]> { [""] = key }));
        Assert.Throws<ArgumentException>(() => new MuleAesGcmPayloadProtector("key", key,
            new Dictionary<string, byte[]> { ["old"] = new byte[5] }));
        await Assert.ThrowsAsync<ArgumentNullException>(async () =>
            await protector.ProtectAsync(null, ReadOnlyMemory<byte>.Empty));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await protector.ProtectAsync(context, ReadOnlyMemory<byte>.Empty, new CancellationToken(true)));
        await Assert.ThrowsAsync<ArgumentNullException>(async () =>
            await protector.UnprotectAsync(null, "current", protectedPayload.Content));
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await protector.UnprotectAsync(context, " ", protectedPayload.Content));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await protector.UnprotectAsync(context, "current", protectedPayload.Content, new CancellationToken(true)));
        await Assert.ThrowsAsync<KeyNotFoundException>(async () =>
            await protector.UnprotectAsync(context, "missing", protectedPayload.Content));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await protector.UnprotectAsync(context, "current", new byte[4]));
        await Assert.ThrowsAnyAsync<CryptographicException>(async () =>
            await protector.UnprotectAsync(context with { Version = 2 }, "current", protectedPayload.Content));
    }

    [Fact]
    public async Task InMemoryStoreIsContentAddressedAndGuardsInvalidReads()
    {
        var store = new InMemoryMulePayloadStore();
        var content = "payload"u8.ToArray();
        var request = new MulePayloadStoreWriteRequest(Key, "contract", 3, content);

        var first = await store.WriteAsync(request);
        var second = await store.WriteAsync(request);
        var restored = await store.ReadAsync(first);

        Assert.Equal(first, second);
        Assert.Equal(content, restored.ToArray());
        Assert.Equal(Key, request.ActionKey);
        Assert.Equal("contract", request.Contract);
        Assert.Equal(3, request.Version);
        Assert.Equal(content, request.Content.ToArray());
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await store.WriteAsync(null));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await store.WriteAsync(request, new CancellationToken(true)));
        await Assert.ThrowsAsync<ArgumentException>(async () => await store.ReadAsync(" "));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await store.ReadAsync(first, new CancellationToken(true)));
        await Assert.ThrowsAsync<KeyNotFoundException>(async () => await store.ReadAsync("missing"));
    }

    private static MulePayloadRegistry Registry(Action<IMulePayloadsBuilder> configure = null, int threshold = 0)
    {
        var registry = new MulePayloadRegistry { ExternalizationThresholdBytes = threshold };
        configure?.Invoke(new MulePayloadsBuilder(new ServiceCollection(), registry));
        return registry;
    }

    private static MulePayloadPipeline Pipeline(
        MulePayloadRegistry registry,
        IMulePayloadStore store = null,
        IMulePayloadProtector protector = null)
        => new(new JsonMuleSerializer(), registry, store, protector);

    private static DurableAction Action(string payload, int version, string type) => new()
    {
        Key = Key,
        Payload = payload,
        PayloadVersion = version,
        PayloadType = type
    };

    private static string Envelope(
        int format = 1,
        int version = 1,
        string contract = "contract",
        string hash = "__valid__",
        string keyId = null,
        string reference = null,
        string inline = "e30=")
    {
        if (hash == "__valid__")
            hash = Convert.ToHexString(SHA256.HashData("{}"u8)).ToLowerInvariant();
        return Prefixed(JsonSerializer.Serialize(new
        {
            format,
            contract,
            version,
            hash,
            keyId,
            reference,
            inline
        }));
    }

    private static string Prefixed(string json)
        => "mule-payload:v1:" + Convert.ToBase64String(Encoding.UTF8.GetBytes(json));

    private sealed record PaymentV1(string OrderId, decimal Amount);
    private sealed record PaymentV2(string OrderId, decimal Amount, string Currency);

    private sealed class RecordingStore : IMulePayloadStore
    {
        public Dictionary<string, byte[]> Payloads { get; } = new();

        public ValueTask<string> WriteAsync(MulePayloadStoreWriteRequest request, CancellationToken cancellationToken = default)
        {
            Payloads["payload"] = request.Content.ToArray();
            return ValueTask.FromResult("payload");
        }

        public ValueTask<ReadOnlyMemory<byte>> ReadAsync(string reference, CancellationToken cancellationToken = default)
            => ValueTask.FromResult<ReadOnlyMemory<byte>>(Payloads[reference]);

        public void Corrupt() => Payloads["payload"][0] ^= 0xff;
    }

    private sealed class EmptyReferenceStore : IMulePayloadStore
    {
        public ValueTask<string> WriteAsync(MulePayloadStoreWriteRequest request, CancellationToken cancellationToken = default)
            => ValueTask.FromResult(" ");

        public ValueTask<ReadOnlyMemory<byte>> ReadAsync(string reference, CancellationToken cancellationToken = default)
            => ValueTask.FromResult(ReadOnlyMemory<byte>.Empty);
    }

    private sealed class InvalidProtector(bool returnNull) : IMulePayloadProtector
    {
        public ValueTask<MuleProtectedPayload> ProtectAsync(MulePayloadProtectionContext context, ReadOnlyMemory<byte> content, CancellationToken cancellationToken = default)
            => ValueTask.FromResult(returnNull ? null : new MuleProtectedPayload(" ", content));

        public ValueTask<ReadOnlyMemory<byte>> UnprotectAsync(MulePayloadProtectionContext context, string keyId, ReadOnlyMemory<byte> content, CancellationToken cancellationToken = default)
            => ValueTask.FromResult(content);
    }
}
