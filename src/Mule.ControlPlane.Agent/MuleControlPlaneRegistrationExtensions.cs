namespace Mule.Configuration;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Mule.ControlPlane;
using Mule.ControlPlane.Agent;
using Mule.Lifecycle;

public static class MuleControlPlaneRegistrationExtensions
{
    public static IMuleRegistrationBuilder UseControlPlaneAgent(
        this IMuleRegistrationBuilder builder,
        Action<MuleControlPlaneAgentOptions> configureAgent,
        Action<IControlPlaneAgentBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configureAgent);
        ArgumentNullException.ThrowIfNull(configure);

        return builder.AddServices(services =>
        {
            services.Configure(configureAgent);
            services.TryAddSingleton<ControlPlaneJournalSignal>();
            services.TryAddSingleton<IControlPlaneJournal, FileControlPlaneJournal>();
            services.TryAddSingleton<ControlPlaneCommandReceiptStore>();
            services.TryAddSingleton<IControlPlaneAuthorizationPolicy, AllowControlPlaneAuthorizationPolicy>();
            services.TryAddEnumerable(ServiceDescriptor.Scoped<IControlPlaneCommandHandler, CancelActionControlPlaneCommandHandler>());
            services.TryAddEnumerable(ServiceDescriptor.Scoped<IControlPlaneCommandHandler, ReplayActionControlPlaneCommandHandler>());
            services.TryAddEnumerable(ServiceDescriptor.Singleton<IMuleLifecycleSubscriber, ControlPlaneAgentLifecycleObserver>());
            services.AddHostedService<ControlPlaneAgentHostedService>();
            configure(new ControlPlaneAgentBuilder(services));
        });
    }
}
