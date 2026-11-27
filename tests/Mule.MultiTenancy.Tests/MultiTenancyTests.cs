namespace Mule.MultiTenancy.Tests;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Mule.Configuration;
using Mule.Enqueue;
using Mule.Execution;
using NSubstitute;

public sealed class MultiTenancyTests
{
    private static readonly ActionKey Key = ActionKey.From("tests.tenant.action");
    private static readonly TenantKey North = TenantKey.From("tenant:north");
    private static readonly TenantKey South = TenantKey.From("tenant:south");
    private static readonly ResourceKey Payments = ResourceKey.From("payments.api");

    [Fact]
    public void Context_Accessor_Should_Scope_Nest_And_Restore_Context()
    {
        var accessor = new AsyncLocalMuleTenantContextAccessor();
        Assert.Null(accessor.Current);
        Assert.Throws<ArgumentNullException>(() => accessor.BeginScope(null));
        Assert.Throws<ArgumentException>(() => new MuleTenantContext(default));

        var outer = new MuleTenantContext(North, Payments);
        var outerScope = accessor.BeginScope(outer);
        Assert.Equal(outer, accessor.Current);
        using (accessor.BeginScope(new MuleTenantContext(South)))
            Assert.Equal(South, accessor.Current.Tenant);
        Assert.Equal(outer, accessor.Current);

        outerScope.Dispose();
        outerScope.Dispose();
        Assert.Null(accessor.Current);
    }

    [Fact]
    public async Task Enqueue_Filter_Should_Propagate_Ambient_Context_And_Authorize()
    {
        var accessor = new AsyncLocalMuleTenantContextAccessor();
        var authorizer = new RecordingAuthorizer(true);
        var filter = CreateEnqueueFilter(accessor, authorizer);
        var options = new EnqueueOptions();
        using var scope = accessor.BeginScope(new MuleTenantContext(North, Payments));

        await filter.ApplyAsync(new MuleEnqueueFilterContext(Key, new Payload("one"), options), default);

        Assert.Equal(North, options.Tenant);
        Assert.Equal(Payments, options.Resource);
        var authorization = Assert.Single(authorizer.Contexts);
        Assert.Equal(MuleTenantOperation.Enqueue, authorization.Operation);
        Assert.Equal(North, authorization.Tenant);
        Assert.Equal(Payments, authorization.Resource);
        Assert.Equal(Key, authorization.ActionKey);
        Assert.Null(authorization.ActionId);
    }

    [Fact]
    public async Task Enqueue_Filter_Should_Read_Metadata_And_Respect_Resource_Propagation_Option()
    {
        var accessor = new AsyncLocalMuleTenantContextAccessor();
        using var scope = accessor.BeginScope(new MuleTenantContext(North, Payments));
        var metadataOptions = new EnqueueOptions();
        metadataOptions.Metadata[MuleMetadata.Tenant] = North.Value;
        metadataOptions.Metadata[MuleMetadata.Resource] = "orders.api";
        var filter = CreateEnqueueFilter(accessor, new RecordingAuthorizer(true));

        await filter.ApplyAsync(new MuleEnqueueFilterContext(Key, new Payload("one"), metadataOptions), default);

        Assert.Equal(North, metadataOptions.Tenant);
        Assert.Equal(ResourceKey.From("orders.api"), metadataOptions.Resource);

        var explicitOptions = new EnqueueOptions { Tenant = North, Resource = Payments };
        await filter.ApplyAsync(new MuleEnqueueFilterContext(Key, new Payload("explicit"), explicitOptions), default);
        Assert.Equal(Payments, explicitOptions.Resource);

        var detachedOptions = new EnqueueOptions { Tenant = South };
        await CreateEnqueueFilter(new AsyncLocalMuleTenantContextAccessor(), new RecordingAuthorizer(true))
            .ApplyAsync(new MuleEnqueueFilterContext(Key, new Payload("detached"), detachedOptions), default);
        Assert.Null(detachedOptions.Resource);

        var noResource = new EnqueueOptions();
        var noResourceFilter = CreateEnqueueFilter(
            accessor,
            new RecordingAuthorizer(true),
            new MuleMultiTenancyOptions { PropagateResource = false });
        await noResourceFilter.ApplyAsync(new MuleEnqueueFilterContext(Key, new Payload("two"), noResource), default);
        Assert.Null(noResource.Resource);
    }

    [Fact]
    public async Task Enqueue_Filter_Should_Reject_Spoofing_And_Unauthorized_Tenants()
    {
        var accessor = new AsyncLocalMuleTenantContextAccessor();
        using var scope = accessor.BeginScope(new MuleTenantContext(North));
        var denied = CreateEnqueueFilter(accessor, new RecordingAuthorizer(false));
        var deniedError = await Assert.ThrowsAsync<MuleTenantAccessDeniedException>(async () =>
            await denied.ApplyAsync(new MuleEnqueueFilterContext(Key, new Payload("one"), new EnqueueOptions()), default));
        Assert.Equal(North, deniedError.Tenant);
        Assert.Equal(MuleTenantOperation.Enqueue, deniedError.Operation);

        var spoofed = new EnqueueOptions { Tenant = South };
        var filter = CreateEnqueueFilter(accessor, new RecordingAuthorizer(true));
        await Assert.ThrowsAsync<MuleTenantAccessDeniedException>(async () =>
            await filter.ApplyAsync(new MuleEnqueueFilterContext(Key, new Payload("two"), spoofed), default));

        var allowed = new EnqueueOptions { Tenant = South };
        var overrideFilter = CreateEnqueueFilter(
            accessor,
            new RecordingAuthorizer(true),
            new MuleMultiTenancyOptions { AllowExplicitTenantOverride = true });
        await overrideFilter.ApplyAsync(new MuleEnqueueFilterContext(Key, new Payload("three"), allowed), default);
        Assert.Equal(South, allowed.Tenant);
    }

    [Fact]
    public async Task Enqueue_Filter_Should_Apply_Required_Tenant_Policy()
    {
        var accessor = new AsyncLocalMuleTenantContextAccessor();
        var required = CreateEnqueueFilter(accessor, new RecordingAuthorizer(true));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await required.ApplyAsync(new MuleEnqueueFilterContext(Key, new Payload("one"), new EnqueueOptions()), default));

        var optional = CreateEnqueueFilter(
            accessor,
            new RecordingAuthorizer(true),
            new MuleMultiTenancyOptions { RequireTenant = false });
        await optional.ApplyAsync(new MuleEnqueueFilterContext(Key, new Payload("two"), new EnqueueOptions()), default);
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await optional.ApplyAsync(null, default));
    }

    [Fact]
    public void Filters_Should_Validate_Constructor_Dependencies()
    {
        var accessor = new AsyncLocalMuleTenantContextAccessor();
        var authorizer = new RecordingAuthorizer(true);
        var options = Options.Create(new MuleMultiTenancyOptions());

        Assert.Throws<ArgumentNullException>(() => new MuleTenantEnqueueFilter(null, authorizer, options));
        Assert.Throws<ArgumentNullException>(() => new MuleTenantEnqueueFilter(accessor, null, options));
        Assert.Throws<ArgumentNullException>(() => new MuleTenantEnqueueFilter(accessor, authorizer, null));
        Assert.Throws<ArgumentNullException>(() => new MuleTenantExecutionFilter(null, authorizer, options));
        Assert.Throws<ArgumentNullException>(() => new MuleTenantExecutionFilter(accessor, null, options));
        Assert.Throws<ArgumentNullException>(() => new MuleTenantExecutionFilter(accessor, authorizer, null));
    }

    [Fact]
    public async Task Execution_Filter_Should_Authorize_Set_And_Restore_Context()
    {
        var accessor = new AsyncLocalMuleTenantContextAccessor();
        var authorizer = new RecordingAuthorizer(true);
        var filter = CreateExecutionFilter(accessor, authorizer);
        using var provider = new ServiceCollection().BuildServiceProvider();
        var action = CreateAction(North, Payments);
        var context = new MuleExecutionFilterContext(action, provider);
        MuleTenantContext observed = null;
        using var outer = accessor.BeginScope(new MuleTenantContext(South));

        await filter.ExecuteAsync(context, _ =>
        {
            observed = accessor.Current;
            return ValueTask.CompletedTask;
        }, default);

        Assert.Equal(North, observed.Tenant);
        Assert.Equal(Payments, observed.Resource);
        Assert.Equal(South, accessor.Current.Tenant);
        var authorization = Assert.Single(authorizer.Contexts);
        Assert.Equal(MuleTenantOperation.Execute, authorization.Operation);
        Assert.Equal(action.Id, authorization.ActionId);
    }

    [Fact]
    public async Task Execution_Filter_Should_Apply_Required_And_Authorization_Policies()
    {
        var accessor = new AsyncLocalMuleTenantContextAccessor();
        using var provider = new ServiceCollection().BuildServiceProvider();
        var withoutTenant = new MuleExecutionFilterContext(CreateAction(), provider);
        var required = CreateExecutionFilter(accessor, new RecordingAuthorizer(true));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await required.ExecuteAsync(withoutTenant, _ => ValueTask.CompletedTask, default));

        var called = false;
        var optional = CreateExecutionFilter(
            accessor,
            new RecordingAuthorizer(true),
            new MuleMultiTenancyOptions { RequireTenant = false });
        await optional.ExecuteAsync(withoutTenant, _ =>
        {
            called = true;
            return ValueTask.CompletedTask;
        }, default);
        Assert.True(called);

        var denied = CreateExecutionFilter(accessor, new RecordingAuthorizer(false));
        await Assert.ThrowsAsync<MuleTenantAccessDeniedException>(async () =>
            await denied.ExecuteAsync(new MuleExecutionFilterContext(CreateAction(North), provider), _ => ValueTask.CompletedTask, default));
        await Assert.ThrowsAsync<ArgumentNullException>(async () =>
            await optional.ExecuteAsync(null, _ => ValueTask.CompletedTask, default));
        await Assert.ThrowsAsync<ArgumentNullException>(async () =>
            await optional.ExecuteAsync(withoutTenant, null, default));
    }

    [Fact]
    public async Task Registration_Should_Be_Chainable_And_Preserve_Custom_Authorizer()
    {
        Assert.Throws<ArgumentNullException>(() => MuleMultiTenancyRegistrationExtensions.UseMultiTenancy(null));
        var custom = Substitute.For<IMuleTenantAuthorizer>();
        var services = new ServiceCollection();
        services.AddSingleton(custom);
        services.AddMule(mule => mule.UseMultiTenancy(options => options.RequireTenant = false));
        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();

        Assert.Same(custom, provider.GetRequiredService<IMuleTenantAuthorizer>());
        Assert.IsType<AsyncLocalMuleTenantContextAccessor>(provider.GetRequiredService<IMuleTenantContextAccessor>());
        Assert.Single(scope.ServiceProvider.GetServices<IMuleEnqueueFilter>());
        Assert.Contains(scope.ServiceProvider.GetServices<IMuleExecutionFilter>(), item => item is MuleTenantExecutionFilter);
        Assert.False(provider.GetRequiredService<IOptions<MuleMultiTenancyOptions>>().Value.RequireTenant);

        var allowAll = new AllowAllMuleTenantAuthorizer();
        Assert.True(await allowAll.AuthorizeAsync(new MuleTenantAuthorizationContext(
            MuleTenantOperation.Enqueue, North, null, Key)));
    }

    private static MuleTenantEnqueueFilter CreateEnqueueFilter(
        IMuleTenantContextAccessor accessor,
        IMuleTenantAuthorizer authorizer,
        MuleMultiTenancyOptions options = null)
        => new(accessor, authorizer, Options.Create(options ?? new MuleMultiTenancyOptions()));

    private static MuleTenantExecutionFilter CreateExecutionFilter(
        IMuleTenantContextAccessor accessor,
        IMuleTenantAuthorizer authorizer,
        MuleMultiTenancyOptions options = null)
        => new(accessor, authorizer, Options.Create(options ?? new MuleMultiTenancyOptions()));

    private static DurableAction CreateAction(TenantKey? tenant = null, ResourceKey? resource = null) => new()
    {
        Id = Ulid.NewUlid(),
        Key = Key,
        Tenant = tenant,
        Resource = resource
    };

    private sealed record Payload(string Value);

    private sealed class RecordingAuthorizer(bool result) : IMuleTenantAuthorizer
    {
        public List<MuleTenantAuthorizationContext> Contexts { get; } = [];

        public ValueTask<bool> AuthorizeAsync(
            MuleTenantAuthorizationContext context,
            CancellationToken cancellationToken = default)
        {
            Contexts.Add(context);
            return ValueTask.FromResult(result);
        }
    }
}
