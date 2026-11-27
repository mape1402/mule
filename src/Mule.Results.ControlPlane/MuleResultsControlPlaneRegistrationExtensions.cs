namespace Mule.Results.ControlPlane;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Mule.ControlPlane.Agent;

public static class MuleResultsControlPlaneRegistrationExtensions
{
    public static IControlPlaneAgentBuilder UseMuleResults(this IControlPlaneAgentBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.PostConfigure<MuleControlPlaneAgentOptions>(options =>
        {
            if (options.Identity == null) return;
            options.Identity = options.Identity with
            {
                Capabilities = options.Identity.Capabilities
                    .Append(MuleResultsControlPlaneContracts.Capability)
                    .Distinct(StringComparer.Ordinal)
                    .ToArray()
            };
        });
        return builder;
    }

    public static IControlPlaneRegistrationBuilder UseMuleResults(this IControlPlaneRegistrationBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IControlPlaneEventProjector, MuleResultsControlPlaneProjection>());
        builder.Services.TryAddSingleton<IMuleResultsControlPlaneQueryService>(provider =>
            provider.GetServices<IControlPlaneEventProjector>()
                .OfType<MuleResultsControlPlaneProjection>()
                .Single());
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IControlPlaneModule, MuleResultsControlPlaneModule>());
        return builder;
    }
}
