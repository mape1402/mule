namespace Mule.ControlPlane.Agent;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Mule.ControlPlane.Transport.Local;

public static class LocalControlPlaneTransportRegistrationExtensions
{
    public static IControlPlaneAgentBuilder UseLocalTransport(this IControlPlaneAgentBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.Replace(ServiceDescriptor.Singleton<IControlPlaneTransport, LocalControlPlaneTransport>());
        return builder;
    }

    public static IControlPlaneAgentBuilder AddLocalReplicaTransport(this IControlPlaneAgentBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IControlPlaneReplicaTransport, LocalControlPlaneTransport>());
        return builder;
    }
}
