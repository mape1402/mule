namespace Mule.Governance.ControlPlane;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Mule.ControlPlane.Agent;
using Mule.ControlPlane.Server;

public static class MuleGovernanceControlPlaneRegistrationExtensions
{
    public static IControlPlaneAgentBuilder UseMuleGovernance(
        this IControlPlaneAgentBuilder builder,
        Action<MuleGovernanceControlPlaneOptions> configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.AddOptions<MuleGovernanceControlPlaneOptions>();
        if (configure != null) builder.Services.Configure(configure);
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IMuleGovernanceObserver, MuleGovernanceControlPlaneObserver>());
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Scoped<IControlPlaneCommandHandler, SetMuleGovernanceLimitCommandHandler>());
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Scoped<IControlPlaneCommandHandler, SetMuleGovernancePausedCommandHandler>());
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Scoped<IControlPlaneCommandHandler, ResetMuleGovernanceCircuitCommandHandler>());
        builder.Services.AddHostedService<MuleGovernanceSnapshotPublisher>();
        builder.Services.PostConfigure<MuleControlPlaneAgentOptions>(options =>
        {
            if (options.Identity == null) return;
            options.Identity = options.Identity with
            {
                Capabilities = options.Identity.Capabilities
                    .Append(MuleGovernanceControlPlaneContracts.Capability)
                    .Distinct(StringComparer.Ordinal)
                    .ToArray()
            };
        });
        return builder;
    }

    public static IControlPlaneRegistrationBuilder UseMuleGovernance(
        this IControlPlaneRegistrationBuilder builder,
        Action<MuleGovernanceControlPlaneOptions> configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.AddOptions<MuleGovernanceControlPlaneOptions>();
        if (configure != null) builder.Services.Configure(configure);
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IControlPlaneEventProjector, MuleGovernanceControlPlaneProjection>());
        builder.Services.TryAddSingleton<IMuleGovernanceControlPlaneQueryService>(provider =>
            provider.GetServices<IControlPlaneEventProjector>()
                .OfType<MuleGovernanceControlPlaneProjection>()
                .Single());
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IControlPlaneModule, MuleGovernanceControlPlaneModule>());
        return builder;
    }
}
