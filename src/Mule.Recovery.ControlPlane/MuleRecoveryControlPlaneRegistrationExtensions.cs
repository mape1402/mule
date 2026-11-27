namespace Mule.ControlPlane.Server;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Mule.Recovery.ControlPlane;

public static class MuleRecoveryControlPlaneRegistrationExtensions
{
    public static IControlPlaneRegistrationBuilder UseMuleRecoveryWorkbench(
        this IControlPlaneRegistrationBuilder builder,
        Action<MuleRecoveryWorkbenchOptions> configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.AddOptions<MuleRecoveryWorkbenchOptions>();
        if (configure != null) builder.Services.Configure(configure);
        builder.Services.TryAddSingleton<MuleRecoveryBatchStore>();
        builder.Services.TryAddScoped<IMuleRecoveryWorkbench, MuleRecoveryWorkbench>();
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IControlPlaneModule, MuleRecoveryControlPlaneModule>());
        return builder;
    }
}
