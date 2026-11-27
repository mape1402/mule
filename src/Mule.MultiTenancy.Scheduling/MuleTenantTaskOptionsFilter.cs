namespace Mule.MultiTenancy.Scheduling;

using Microsoft.Extensions.Options;
using Mule.Scheduling;

internal sealed class MuleTenantTaskOptionsFilter : IMuleTaskOptionsFilter
{
    private readonly IMuleTenantContextAccessor _accessor;
    private readonly MuleMultiTenancyOptions _options;

    public MuleTenantTaskOptionsFilter(
        IMuleTenantContextAccessor accessor,
        IOptions<MuleMultiTenancyOptions> options)
    {
        _accessor = accessor ?? throw new ArgumentNullException(nameof(accessor));
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
    }

    public ValueTask ApplyAsync(MuleTaskEnqueueFilterContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        (context.Options.Tenant, context.Options.Resource) = Resolve(
            context.Options.Tenant,
            context.Options.Resource);
        return ValueTask.CompletedTask;
    }

    public ValueTask ApplyAsync(MuleTaskScheduleFilterContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        (context.Options.Tenant, context.Options.Resource) = Resolve(
            context.Options.Tenant,
            context.Options.Resource);
        return ValueTask.CompletedTask;
    }

    private (TenantKey? Tenant, ResourceKey? Resource) Resolve(
        TenantKey? requestedTenant,
        ResourceKey? requestedResource)
    {
        var ambient = _accessor.Current;
        if (ambient != null && requestedTenant is { } explicitTenant
            && explicitTenant != ambient.Tenant && !_options.AllowExplicitTenantOverride)
            throw new MuleTenantAccessDeniedException(explicitTenant, MuleTenantOperation.Enqueue);

        var tenant = requestedTenant ?? ambient?.Tenant;
        if (tenant == null && _options.RequireTenant)
            throw new InvalidOperationException("A tenant context is required to schedule Mule tasks.");
        var resource = requestedResource;
        if (resource == null && _options.PropagateResource)
            resource = ambient?.Resource;
        return (tenant, resource);
    }
}
