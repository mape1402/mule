namespace Mule.MultiTenancy;

using Microsoft.Extensions.Options;
using Mule.Execution;

internal sealed class MuleTenantExecutionFilter : IMuleExecutionFilter
{
    private readonly IMuleTenantContextAccessor _accessor;
    private readonly IMuleTenantAuthorizer _authorizer;
    private readonly MuleMultiTenancyOptions _options;

    public MuleTenantExecutionFilter(
        IMuleTenantContextAccessor accessor,
        IMuleTenantAuthorizer authorizer,
        IOptions<MuleMultiTenancyOptions> options)
    {
        _accessor = accessor ?? throw new ArgumentNullException(nameof(accessor));
        _authorizer = authorizer ?? throw new ArgumentNullException(nameof(authorizer));
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
    }

    public async ValueTask ExecuteAsync(
        MuleExecutionFilterContext context,
        MuleExecutionDelegate next,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(next);
        var action = context.Action;
        if (action.Tenant is not { } tenant)
        {
            if (_options.RequireTenant)
                throw new InvalidOperationException("The durable action does not contain a tenant.");
            await next(cancellationToken);
            return;
        }

        var authorization = new MuleTenantAuthorizationContext(
            MuleTenantOperation.Execute,
            tenant,
            action.Resource,
            action.Key,
            action.Id);
        if (!await _authorizer.AuthorizeAsync(authorization, cancellationToken))
            throw new MuleTenantAccessDeniedException(tenant, MuleTenantOperation.Execute);

        using (_accessor.BeginScope(new MuleTenantContext(tenant, action.Resource)))
            await next(cancellationToken);
    }
}
