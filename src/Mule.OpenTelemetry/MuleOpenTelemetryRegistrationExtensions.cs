namespace Mule.Configuration;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Mule.Execution;
using Mule.Lifecycle;
using Mule.OpenTelemetry;

public static class MuleOpenTelemetryRegistrationExtensions
{
    public static IMuleRegistrationBuilder UseOpenTelemetry(
        this IMuleRegistrationBuilder builder,
        Action<MuleOpenTelemetryOptions> configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.AddServices(services =>
        {
            services.AddOptions<MuleOpenTelemetryOptions>();
            if (configure != null) services.Configure(configure);
            services.TryAddSingleton<MuleTelemetryInstrumentation>();
            services.TryAddEnumerable(ServiceDescriptor.Singleton<IMuleExecutionFilter, MuleTelemetryExecutionFilter>());
            services.TryAddEnumerable(ServiceDescriptor.Singleton<IMuleLifecycleSubscriber, MuleTelemetryLifecycleSubscriber>());
        });
    }
}
