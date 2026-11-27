namespace Mule.Configuration;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Mule.Execution;
using Mule.Results;

public static class MuleResultsRegistrationExtensions
{
    public static IMuleRegistrationBuilder UseResults(
        this IMuleRegistrationBuilder builder,
        Action<MuleResultsOptions> configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.AddServices(services =>
        {
            services.AddOptions<MuleResultsOptions>();
            if (configure != null) services.Configure(configure);
            services.TryAddSingleton<IMuleResultsStorage, InMemoryMuleResultsStorage>();
            services.TryAddScoped<MuleResultContextAccessor>();
            services.TryAddScoped<IMuleResultReporter, MuleResultReporter>();
            services.TryAddEnumerable(ServiceDescriptor.Scoped<IMuleExecutionFilter, MuleResultsExecutionFilter>());
        });
    }
}
