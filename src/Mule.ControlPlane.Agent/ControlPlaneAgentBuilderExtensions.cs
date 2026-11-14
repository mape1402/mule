namespace Mule.ControlPlane.Agent;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

public static class ControlPlaneAgentBuilderExtensions
{
    public static IControlPlaneAgentBuilder AddCommandHandler<THandler>(this IControlPlaneAgentBuilder builder)
        where THandler : class, IControlPlaneCommandHandler
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.TryAddEnumerable(ServiceDescriptor.Scoped<IControlPlaneCommandHandler, THandler>());
        return builder;
    }

    public static IControlPlaneAgentBuilder UseCommandAuthorization<TPolicy>(this IControlPlaneAgentBuilder builder)
        where TPolicy : class, IControlPlaneAuthorizationPolicy
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.Replace(ServiceDescriptor.Singleton<IControlPlaneAuthorizationPolicy, TPolicy>());
        return builder;
    }
}
