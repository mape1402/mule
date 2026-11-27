namespace Mule.Payloads;

using System.Text.Json.Nodes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

internal sealed class MulePayloadsBuilder(
    IServiceCollection services,
    MulePayloadRegistry registry) : IMulePayloadsBuilder
{
    public IMulePayloadsBuilder For<TPayload>(
        ActionKey actionKey,
        Action<IMulePayloadSchemaBuilder> configure = null)
    {
        if (string.IsNullOrWhiteSpace(actionKey.Value))
            throw new ArgumentException("Action key must be provided.", nameof(actionKey));

        var schema = new MulePayloadSchemaBuilder(typeof(TPayload));
        configure?.Invoke(schema);
        registry.Add(schema.Build(actionKey));
        return this;
    }

    public IMulePayloadsBuilder UseExternalStore<TStore>(int thresholdBytes = 64 * 1024)
        where TStore : class, IMulePayloadStore
    {
        services.TryAddSingleton<TStore>();
        return UseExternalStore(provider => provider.GetRequiredService<TStore>(), thresholdBytes);
    }

    public IMulePayloadsBuilder UseExternalStore(
        Func<IServiceProvider, IMulePayloadStore> factory,
        int thresholdBytes = 64 * 1024)
    {
        ArgumentNullException.ThrowIfNull(factory);
        if (thresholdBytes <= 0)
            throw new ArgumentOutOfRangeException(nameof(thresholdBytes));

        registry.ExternalizationThresholdBytes = thresholdBytes;
        services.Replace(ServiceDescriptor.Singleton<IMulePayloadStore>(factory));
        return this;
    }

    public IMulePayloadsBuilder ProtectWith<TProtector>()
        where TProtector : class, IMulePayloadProtector
    {
        services.TryAddSingleton<TProtector>();
        return ProtectWith(provider => provider.GetRequiredService<TProtector>());
    }

    public IMulePayloadsBuilder ProtectWith(
        Func<IServiceProvider, IMulePayloadProtector> factory)
    {
        ArgumentNullException.ThrowIfNull(factory);
        services.Replace(ServiceDescriptor.Singleton<IMulePayloadProtector>(factory));
        return this;
    }

    private sealed class MulePayloadSchemaBuilder(Type payloadType) : IMulePayloadSchemaBuilder
    {
        private readonly Dictionary<int, Func<JsonNode, JsonNode>> _upcasters = new();
        private int _currentVersion = 1;
        private string _contract = payloadType.AssemblyQualifiedName;

        public IMulePayloadSchemaBuilder CurrentVersion(int version)
        {
            if (version < 1) throw new ArgumentOutOfRangeException(nameof(version));
            _currentVersion = version;
            return this;
        }

        public IMulePayloadSchemaBuilder Contract(string contract)
        {
            if (string.IsNullOrWhiteSpace(contract))
                throw new ArgumentException("Payload contract must be provided.", nameof(contract));
            _contract = contract.Trim();
            return this;
        }

        public IMulePayloadSchemaBuilder Upcast(int fromVersion, Func<JsonNode, JsonNode> upcaster)
        {
            if (fromVersion < 1) throw new ArgumentOutOfRangeException(nameof(fromVersion));
            ArgumentNullException.ThrowIfNull(upcaster);
            if (!_upcasters.TryAdd(fromVersion, upcaster))
                throw new InvalidOperationException($"An upcaster from version {fromVersion} is already registered.");
            return this;
        }

        public MulePayloadSchema Build(ActionKey actionKey)
        {
            if (_upcasters.Keys.Any(version => version >= _currentVersion))
                throw new InvalidOperationException("Upcasters must start below the current payload version.");
            return new(actionKey, payloadType, _contract, _currentVersion, _upcasters);
        }
    }
}
