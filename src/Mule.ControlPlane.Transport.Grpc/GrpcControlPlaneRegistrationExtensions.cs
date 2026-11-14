namespace Mule.ControlPlane.Agent;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Mule.ControlPlane.Server;
using Mule.ControlPlane.Transport.Grpc;

public static class GrpcControlPlaneRegistrationExtensions
{
    public static IControlPlaneAgentBuilder UseGrpcTransport(
        this IControlPlaneAgentBuilder builder,
        Action<GrpcControlPlaneOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);
        builder.Services.Configure(configure);
        builder.Services.Replace(ServiceDescriptor.Singleton<IControlPlaneTransport, GrpcControlPlaneTransport>());
        return builder;
    }

    public static IControlPlaneRegistrationBuilder UseGrpcServer(this IControlPlaneRegistrationBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.AddGrpc();
        return builder;
    }

    public static IEndpointRouteBuilder MapMuleControlPlaneGrpc(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        endpoints.MapGrpcService<ControlPlaneGrpcService>();
        return endpoints;
    }
}
