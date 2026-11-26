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
}
