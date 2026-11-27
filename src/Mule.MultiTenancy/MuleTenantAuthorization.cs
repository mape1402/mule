namespace Mule.MultiTenancy;

public enum MuleTenantOperation
{
    Enqueue = 0,
    Execute = 1
}

public sealed class MuleTenantAuthorizationContext
{
    public MuleTenantAuthorizationContext(
        MuleTenantOperation operation,
        TenantKey tenant,
        ResourceKey? resource,
        ActionKey actionKey,
        Ulid? actionId = null)
    {
        Operation = operation;
        Tenant = tenant;
        Resource = resource;
        ActionKey = actionKey;
        ActionId = actionId;
    }

    public MuleTenantOperation Operation { get; }
    public TenantKey Tenant { get; }
    public ResourceKey? Resource { get; }
    public ActionKey ActionKey { get; }
    public Ulid? ActionId { get; }
}

public interface IMuleTenantAuthorizer
{
    ValueTask<bool> AuthorizeAsync(
        MuleTenantAuthorizationContext context,
        CancellationToken cancellationToken = default);
}

public sealed class MuleTenantAccessDeniedException : UnauthorizedAccessException
{
    public MuleTenantAccessDeniedException(TenantKey tenant, MuleTenantOperation operation)
        : base($"Tenant '{tenant}' is not authorized to {operation.ToString().ToLowerInvariant()} this Mule action.")
    {
        Tenant = tenant;
        Operation = operation;
    }

    public TenantKey Tenant { get; }

    public MuleTenantOperation Operation { get; }
}

internal sealed class AllowAllMuleTenantAuthorizer : IMuleTenantAuthorizer
{
    public ValueTask<bool> AuthorizeAsync(
        MuleTenantAuthorizationContext context,
        CancellationToken cancellationToken = default)
        => ValueTask.FromResult(true);
}
