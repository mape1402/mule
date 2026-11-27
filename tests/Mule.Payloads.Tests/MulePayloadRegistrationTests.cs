namespace Mule.Payloads.Tests;

using System.Text.Json.Nodes;
using Microsoft.Extensions.DependencyInjection;
using Mule.Configuration;

public sealed class MulePayloadRegistrationTests
{
    private static readonly ActionKey Key = ActionKey.From("sample.action.v1");

    [Fact]
    public void RegistrationIsChainableAndResolvesConfiguredInfrastructure()
    {
        var services = new ServiceCollection();
        services.AddMule(mule => mule.UsePayloads(payloads => payloads
            .For<Request>(Key, schema => schema.CurrentVersion(2).Contract("sample.request")
                .Upcast(1, value => value))
            .UseExternalStore<InMemoryMulePayloadStore>(32)
            .ProtectWith<TestProtector>()));
        using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });

        Assert.IsType<MulePayloadPipeline>(provider.GetRequiredService<IMulePayloadPipeline>());
        Assert.IsType<InMemoryMulePayloadStore>(provider.GetRequiredService<IMulePayloadStore>());
        Assert.IsType<TestProtector>(provider.GetRequiredService<IMulePayloadProtector>());
    }

    [Fact]
    public void BuilderRejectsInvalidSchemasStoresAndProtectors()
    {
        var services = new ServiceCollection();
        var registry = new MulePayloadRegistry();
        var builder = new MulePayloadsBuilder(services, registry);

        Assert.Throws<ArgumentException>(() => builder.For<Request>(default));
        builder.For<Request>(Key);
        Assert.Throws<InvalidOperationException>(() => builder.For<Request>(Key));
        Assert.Throws<ArgumentOutOfRangeException>(() => new MulePayloadsBuilder(services, new()).For<Request>(
            Key, schema => schema.CurrentVersion(0)));
        Assert.Throws<ArgumentException>(() => new MulePayloadsBuilder(services, new()).For<Request>(
            Key, schema => schema.Contract(" ")));
        Assert.Throws<ArgumentOutOfRangeException>(() => new MulePayloadsBuilder(services, new()).For<Request>(
            Key, schema => schema.Upcast(0, value => value)));
        Assert.Throws<ArgumentNullException>(() => new MulePayloadsBuilder(services, new()).For<Request>(
            Key, schema => schema.Upcast(1, null)));
        Assert.Throws<InvalidOperationException>(() => new MulePayloadsBuilder(services, new()).For<Request>(
            Key, schema => schema.CurrentVersion(2).Upcast(1, value => value).Upcast(1, value => value)));
        Assert.Throws<InvalidOperationException>(() => new MulePayloadsBuilder(services, new()).For<Request>(
            Key, schema => schema.CurrentVersion(1).Upcast(1, value => value)));
        Assert.Throws<ArgumentNullException>(() => builder.UseExternalStore(null));
        Assert.Throws<ArgumentOutOfRangeException>(() => builder.UseExternalStore(_ => new InMemoryMulePayloadStore(), 0));
        Assert.Throws<ArgumentNullException>(() => builder.ProtectWith(null));
    }

    [Fact]
    public void RegistrationGuardsBuilderAndConfiguration()
    {
        var services = new ServiceCollection();
        var builder = new RegistrationBuilder(services);
        Assert.Throws<ArgumentNullException>(() => MulePayloadRegistrationExtensions.UsePayloads(null, _ => { }));
        Assert.Throws<ArgumentNullException>(() => builder.UsePayloads(null));
    }

    private sealed record Request(string Value);

    private sealed class TestProtector : IMulePayloadProtector
    {
        public ValueTask<MuleProtectedPayload> ProtectAsync(MulePayloadProtectionContext context, ReadOnlyMemory<byte> content, CancellationToken cancellationToken = default)
            => ValueTask.FromResult(new MuleProtectedPayload("test", content));

        public ValueTask<ReadOnlyMemory<byte>> UnprotectAsync(MulePayloadProtectionContext context, string keyId, ReadOnlyMemory<byte> content, CancellationToken cancellationToken = default)
            => ValueTask.FromResult(content);
    }

    private sealed class RegistrationBuilder(IServiceCollection services) : IMuleRegistrationBuilder
    {
        public IMuleRegistrationBuilder Configure(Action<MuleSettings> configure) => this;
        public IMuleRegistrationBuilder AddServices(Action<IServiceCollection> configure)
        {
            configure(services);
            return this;
        }
        public IMuleRegistrationBuilder UseRecovery(MuleRecoveryMode mode) => this;
        public IMuleRegistrationBuilder UseCleanup(MuleCleanupMode mode) => this;
        public IMuleRegistrationBuilder UseCleanup(Action<IMuleCleanupBuilder> configure) => this;
        public IMuleRegistrationBuilder AddActionsFromAssembly(System.Reflection.Assembly assembly) => this;
        public IMuleRegistrationBuilder AddActionsFromAssemblyContaining<TMarker>() => this;
        public IMuleRegistrationBuilder For<TAction, TPayload>(ActionKey key) where TAction : class, IMuleAction<TPayload> => this;
        public IMuleRegistrationBuilder For<TService, TPayload>(ActionKey key, Func<TService, MuleActionContext<TPayload>, CancellationToken, ValueTask> execute) where TService : notnull => this;
        public IMuleRegistrationBuilder For<TService, TPayload>(ActionKey key, Func<TService, MuleActionContext<TPayload>, CancellationToken, Task> execute) where TService : notnull => this;
    }
}
