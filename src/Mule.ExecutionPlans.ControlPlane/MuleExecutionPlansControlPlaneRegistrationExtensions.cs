namespace Mule.ExecutionPlans.ControlPlane;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Mule.ControlPlane.Agent;

public static class MuleExecutionPlansControlPlaneRegistrationExtensions
{
    public static IControlPlaneAgentBuilder UseMuleExecutionPlans(this IControlPlaneAgentBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.PostConfigure<MuleControlPlaneAgentOptions>(options =>
        {
            if (options.Identity == null) return;
            options.Identity = options.Identity with
            {
                Capabilities = options.Identity.Capabilities
                    .Append(MuleExecutionPlansControlPlaneContracts.Capability)
                    .Distinct(StringComparer.Ordinal)
                    .ToArray()
            };
        });
        return builder;
    }

    public static IControlPlaneRegistrationBuilder UseMuleExecutionPlans(
        this IControlPlaneRegistrationBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IControlPlaneEventProjector, MuleExecutionPlansControlPlaneProjection>());
        builder.Services.TryAddSingleton<IMuleExecutionPlansControlPlaneQueryService>(provider =>
            provider.GetServices<IControlPlaneEventProjector>()
                .OfType<MuleExecutionPlansControlPlaneProjection>()
                .Single());
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IControlPlaneModule, MuleExecutionPlansControlPlaneModule>());
        return builder;
    }
}
