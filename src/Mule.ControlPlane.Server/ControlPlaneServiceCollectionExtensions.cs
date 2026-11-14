namespace Microsoft.Extensions.DependencyInjection;

using Microsoft.Extensions.DependencyInjection.Extensions;
using Mule.ControlPlane;
using Mule.ControlPlane.Server;

public static class ControlPlaneServiceCollectionExtensions
{
    public static IServiceCollection AddMuleControlPlane(
        this IServiceCollection services,
        Action<IControlPlaneRegistrationBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        services.TryAddSingleton(TimeProvider.System);
        services.AddOptions<MuleControlPlaneServerOptions>();
        services.TryAddSingleton<ControlPlaneCommandSignal>();
        services.TryAddSingleton<IControlPlanePayloadSanitizer, DefaultControlPlanePayloadSanitizer>();
        services.TryAddSingleton<IControlPlaneChangePublisher, NullControlPlaneChangePublisher>();
        services.TryAddScoped<IControlPlaneIngestion, ControlPlaneIngestion>();
        services.TryAddScoped<IControlPlaneCommandService, ControlPlaneCommandService>();
        services.TryAddScoped<IControlPlaneCommandSource, ControlPlaneCommandSource>();
        configure(new ControlPlaneRegistrationBuilder(services));
        return services;
    }
}
