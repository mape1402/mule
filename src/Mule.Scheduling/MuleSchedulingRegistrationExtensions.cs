namespace Mule.Configuration;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Mule.Scheduling;

public static class MuleSchedulingRegistrationExtensions
{
    public static IMuleRegistrationBuilder UseScheduling(
        this IMuleRegistrationBuilder builder,
        Action<IMuleSchedulingBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        builder.For<MuleScheduledTaskAction, MuleScheduledTaskInvocation>(MuleScheduledTaskAction.Key);

        var registry = new MuleTaskRegistry();
        builder.AddServices(services =>
        {
            services.AddOptions<MuleSchedulingSettings>();
            configure(new MuleSchedulingBuilder(services, registry));
            services.AddSingleton(registry);
            services.TryAddSingleton<MuleSchedulingSignal>();
            services.TryAddSingleton<IMuleSchedulingStorage, InMemoryMuleSchedulingStorage>();
            services.TryAddScoped<MuleTaskScheduler>();
            services.TryAddScoped<IMuleTaskScheduler>(provider => provider.GetRequiredService<MuleTaskScheduler>());
            services.TryAddScoped<IMuleScheduleManager, MuleScheduleManager>();
            services.TryAddSingleton<MuleSchedulingCoordinator>();
            services.AddSingleton<IHostedService, MuleSchedulingHostedService>();
        });
        return builder;
    }
}
