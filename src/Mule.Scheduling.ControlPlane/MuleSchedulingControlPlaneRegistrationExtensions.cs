namespace Mule.Scheduling.ControlPlane;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Mule.ControlPlane.Agent;
using Mule.ControlPlane.Server;

public static class MuleSchedulingControlPlaneRegistrationExtensions
{
    public static IControlPlaneAgentBuilder UseMuleScheduling(this IControlPlaneAgentBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IMuleSchedulingObserver, MuleSchedulingControlPlaneObserver>());
        builder.Services.TryAddEnumerable(ServiceDescriptor.Scoped<IControlPlaneCommandHandler, PauseMuleScheduleCommandHandler>());
        builder.Services.TryAddEnumerable(ServiceDescriptor.Scoped<IControlPlaneCommandHandler, ResumeMuleScheduleCommandHandler>());
        builder.Services.TryAddEnumerable(ServiceDescriptor.Scoped<IControlPlaneCommandHandler, TriggerMuleScheduleCommandHandler>());
        builder.Services.TryAddEnumerable(ServiceDescriptor.Scoped<IControlPlaneCommandHandler, DeleteMuleScheduleCommandHandler>());
        builder.Services.PostConfigure<MuleControlPlaneAgentOptions>(options =>
        {
            if (options.Identity == null) return;
            options.Identity = options.Identity with
            {
                Capabilities = options.Identity.Capabilities
                    .Append(MuleSchedulingControlPlaneContracts.Capability)
                    .Distinct(StringComparer.Ordinal)
                    .ToArray()
            };
        });
        return builder;
    }

    public static IControlPlaneRegistrationBuilder UseMuleScheduling(this IControlPlaneRegistrationBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IControlPlaneEventProjector, MuleSchedulingControlPlaneProjection>());
        builder.Services.TryAddSingleton<IMuleSchedulingControlPlaneQueryService>(provider =>
            provider.GetServices<IControlPlaneEventProjector>()
                .OfType<MuleSchedulingControlPlaneProjection>()
                .Single());
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IControlPlaneModule, MuleSchedulingControlPlaneModule>());
        return builder;
    }
}
