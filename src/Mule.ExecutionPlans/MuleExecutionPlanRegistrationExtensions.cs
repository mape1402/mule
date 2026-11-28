namespace Mule.Configuration;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Mule.ExecutionPlans;
using Mule.Lifecycle;

public static class MuleExecutionPlanRegistrationExtensions
{
    public static IMuleRegistrationBuilder UseExecutionPlans(
        this IMuleRegistrationBuilder builder,
        Action<MuleExecutionPlansOptions> configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.AddServices(services =>
        {
            services.AddOptions<MuleExecutionPlansOptions>();
            if (configure != null) services.Configure(configure);
            services.TryAddSingleton<IMuleExecutionPlanStore, InMemoryMuleExecutionPlanStore>();
            services.TryAddSingleton<MuleExecutionPlanSignal>();
            services.TryAddScoped<IMuleExecutionStorage>(provider =>
                provider.GetRequiredService<IMuleStorage>() as IMuleExecutionStorage
                ?? throw new InvalidOperationException(
                    "Execution Plans requires an IMuleStorage provider that implements IMuleExecutionStorage."));
            services.TryAddScoped<MuleExecutionPlanEngine>();
            services.TryAddScoped<IMuleExecutionPlanClient, MuleExecutionPlanClient>();
            services.TryAddEnumerable(ServiceDescriptor.Singleton<IMuleLifecycleSubscriber, MuleExecutionPlanLifecycleSubscriber>());
            services.AddHostedService<MuleExecutionPlanHostedService>();
        });
    }
}
