namespace Mule.Configuration;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Mule.Scheduling;

public static class MuleSchedulingRegistrationExtensions
{
    public static IMuleRegistrationBuilder UseScheduling(
        this IMuleRegistrationBuilder builder,
        Action<IMuleSchedulingBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        var registry = new MuleTaskRegistry();
        builder.AddServices(services =>
        {
            services.AddOptions<MuleSchedulingSettings>();
            configure(new MuleSchedulingBuilder(services, registry));
            services.AddSingleton(registry);
            services.TryAddSingleton<MuleSchedulingSignal>();
            services.TryAddSingleton<IMuleSchedulingStorage, InMemoryMuleSchedulingStorage>();
            services.TryAddScoped<IMuleTaskScheduler, MuleTaskScheduler>();
        });
        return builder;
    }
}
