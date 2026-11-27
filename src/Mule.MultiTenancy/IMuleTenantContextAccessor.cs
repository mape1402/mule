namespace Mule.MultiTenancy;

public interface IMuleTenantContextAccessor
{
    MuleTenantContext Current { get; }

    IDisposable BeginScope(MuleTenantContext context);
}
