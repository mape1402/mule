namespace Mule.Configuration;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using Mule.Execution;
using Mule.Governance;

public static class MuleGovernanceRegistrationExtensions
{
    public static IMuleRegistrationBuilder UseGovernance(
        this IMuleRegistrationBuilder builder,
        Action<MuleGovernanceOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        return builder.AddServices(services =>
        {
            services.AddOptions<MuleGovernanceOptions>().Configure(configure);
            services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IValidateOptions<MuleGovernanceOptions>, MuleGovernanceOptionsValidator>());
            services.TryAddSingleton<MuleGovernanceCoordinator>();
            services.TryAddSingleton<IMuleGovernanceDiagnostics>(provider =>
                provider.GetRequiredService<MuleGovernanceCoordinator>());
            services.TryAddSingleton<IMuleGovernanceManager>(provider =>
                provider.GetRequiredService<MuleGovernanceCoordinator>());
            services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IMuleExecutionFilter, MuleGovernanceExecutionFilter>());
        });
    }
}
