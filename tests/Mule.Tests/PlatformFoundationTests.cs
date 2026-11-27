namespace Mule.Tests;

using Microsoft.Extensions.DependencyInjection;
using Mule.Lifecycle;
using NSubstitute;

public sealed class PlatformFoundationTests
{
    private static readonly ActionKey Key = ActionKey.From("tests.foundation");

    [Fact]
    public void TypedKeys_Should_Validate_And_Use_Ordinal_Equality()
    {
        var tenant = TenantKey.From("tenant:north");
        var resource = ResourceKey.From("payments.api");

        Assert.Equal("tenant:north", tenant.Value);
        Assert.Equal("tenant:north", tenant.ToString());
        Assert.True(tenant == TenantKey.From("tenant:north"));
        Assert.True(tenant != TenantKey.From("tenant:south"));
        Assert.True(tenant.Equals((object)TenantKey.From("tenant:north")));
        Assert.False(tenant.Equals("tenant:north"));
        Assert.Equal(default(TenantKey).GetHashCode(), default(TenantKey).GetHashCode());

        Assert.Equal("payments.api", resource.Value);
        Assert.Equal("payments.api", resource.ToString());
        Assert.True(resource == ResourceKey.From("payments.api"));
        Assert.True(resource != ResourceKey.From("billing.api"));
        Assert.True(resource.Equals((object)ResourceKey.From("payments.api")));
        Assert.False(resource.Equals("payments.api"));
        Assert.Equal(default(ResourceKey).GetHashCode(), default(ResourceKey).GetHashCode());

        Assert.Throws<ArgumentException>(() => TenantKey.From(" "));
        Assert.Throws<ArgumentException>(() => TenantKey.From("bad key"));
        Assert.Throws<ArgumentException>(() => TenantKey.From(new string('x', 129)));
        Assert.Throws<ArgumentException>(() => ResourceKey.From(" "));
        Assert.Throws<ArgumentException>(() => ResourceKey.From("bad key"));
        Assert.Throws<ArgumentException>(() => ResourceKey.From(new string('x', 129)));
    }

    [Fact]
    public async Task LifecycleObserver_Should_Fan_Out_To_All_Subscribers()
    {
        var first = Substitute.For<IMuleLifecycleSubscriber>();
        var second = Substitute.For<IMuleLifecycleSubscriber>();
        var services = new ServiceCollection();
        services.AddSingleton(first);
        services.AddSingleton(second);
        services.AddMule();
        await using var provider = services.BuildServiceProvider();
        var lifecycleEvent = new MuleLifecycleEvent
        {
            Kind = MuleLifecycleEventKind.ActionCreated,
            OccurredOnUtc = DateTimeOffset.UtcNow
        };

        await provider.GetRequiredService<IMuleLifecycleObserver>().OnEventAsync(lifecycleEvent);

        await first.Received(1).OnEventAsync(lifecycleEvent, Arg.Any<CancellationToken>());
        await second.Received(1).OnEventAsync(lifecycleEvent, Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task DefaultPayloadPipeline_Should_Serialize_Deserialize_And_Honor_Version()
    {
        var pipeline = new DefaultMulePayloadPipeline(new JsonMuleSerializer());
        var value = new Payload("value");

        var serialized = await pipeline.SerializeAsync(Key, value, 3);
        var action = new DurableAction
        {
            Key = Key,
            Payload = serialized.Content,
            PayloadType = serialized.Type,
            PayloadVersion = serialized.Version
        };
        var deserialized = await pipeline.DeserializeAsync(action, typeof(Payload));
        var incompatible = new DurableAction
        {
            Key = Key,
            Payload = serialized.Content,
            PayloadType = typeof(string).AssemblyQualifiedName,
            PayloadVersion = serialized.Version
        };

        Assert.Equal(3, serialized.Version);
        Assert.Equal(value, deserialized);
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await pipeline.DeserializeAsync(incompatible, typeof(Payload)));
        Assert.Equal(1, (await pipeline.SerializeAsync(Key, value, -1)).Version);
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await pipeline.SerializeAsync(Key, null));
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await pipeline.DeserializeAsync(null, typeof(Payload)));
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await pipeline.DeserializeAsync(action, null));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await pipeline.SerializeAsync(Key, value, cancellationToken: new CancellationToken(true)));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await pipeline.DeserializeAsync(action, typeof(Payload), new CancellationToken(true)));
        Assert.Throws<ArgumentNullException>(() => new DefaultMulePayloadPipeline(null));
    }

    private sealed record Payload(string Value);
}
