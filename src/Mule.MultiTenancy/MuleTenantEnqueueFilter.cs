namespace Mule.MultiTenancy;

using Microsoft.Extensions.Options;
using Mule.Enqueue;

internal sealed class MuleTenantEnqueueFilter : IMuleEnqueueFilter
{
    private readonly IMuleTenantContextAccessor _accessor;
    private readonly IMuleTenantAuthorizer _authorizer;
    private readonly MuleMultiTenancyOptions _options;

    public MuleTenantEnqueueFilter(
        IMuleTenantContextAccessor accessor,
        IMuleTenantAuthorizer authorizer,
        IOptions<MuleMultiTenancyOptions> options)
    {
        _accessor = accessor ?? throw new ArgumentNullException(nameof(accessor));
        _authorizer = authorizer ?? throw new ArgumentNullException(nameof(authorizer));
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
    }

    public async ValueTask ApplyAsync(MuleEnqueueFilterContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        var ambient = _accessor.Current;
        var requestedTenant = context.Options.Tenant ?? ReadTenant(context.Options.Metadata);
        var requestedResource = context.Options.Resource ?? ReadResource(context.Options.Metadata);

        if (ambient != null && requestedTenant is { } explicitTenant
            && explicitTenant != ambient.Tenant && !_options.AllowExplicitTenantOverride)
            throw new MuleTenantAccessDeniedException(explicitTenant, MuleTenantOperation.Enqueue);

        var tenant = requestedTenant ?? ambient?.Tenant;
        if (tenant == null)
        {
            if (_options.RequireTenant)
                throw new InvalidOperationException("A tenant context is required to enqueue Mule actions.");
            return;
        }

        var resource = requestedResource;
        if (resource == null && _options.PropagateResource)
            resource = ambient?.Resource;

        var authorization = new MuleTenantAuthorizationContext(
            MuleTenantOperation.Enqueue,
            tenant.Value,
            resource,
            context.ActionKey);
        if (!await _authorizer.AuthorizeAsync(authorization, cancellationToken))
            throw new MuleTenantAccessDeniedException(tenant.Value, MuleTenantOperation.Enqueue);

        context.Options.Tenant = tenant;
        context.Options.Resource = resource;
    }

    private static TenantKey? ReadTenant(IDictionary<string, string> metadata)
        => metadata.TryGetValue(MuleMetadata.Tenant, out var value) && !string.IsNullOrWhiteSpace(value)
            ? TenantKey.From(value)
            : null;

    private static ResourceKey? ReadResource(IDictionary<string, string> metadata)
        => metadata.TryGetValue(MuleMetadata.Resource, out var value) && !string.IsNullOrWhiteSpace(value)
            ? ResourceKey.From(value)
            : null;
}
