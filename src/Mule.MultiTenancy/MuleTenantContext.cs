namespace Mule.MultiTenancy;

public sealed class MuleTenantContext
{
    public MuleTenantContext(TenantKey tenant, ResourceKey? resource = null)
    {
        if (string.IsNullOrWhiteSpace(tenant.Value))
            throw new ArgumentException("A tenant is required.", nameof(tenant));
        Tenant = tenant;
        Resource = resource;
    }

    public TenantKey Tenant { get; }

    public ResourceKey? Resource { get; }
}
