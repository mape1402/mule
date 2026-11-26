namespace Microsoft.Extensions.DependencyInjection;

using global::CrowCast.Configuration;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Mule;
using Mule.Configuration;
using Mule.CrowCast;
using Mule.Dispatching;

public static class MuleCrowCastRegistrationBuilderExtensions
{
    internal const string PendingWorkMessageType = "mule.pending-work.v1";

    public static IMuleRegistrationBuilder UseCrowCast(
        this IMuleRegistrationBuilder builder,
        CrowCastBuilder crowCast,
        Action<MuleCrowCastOptions> configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(crowCast);

        crowCast
            .AddMessageHandler<MulePendingWorkBatchV1, CrowCastPendingWorkHandler>(PendingWorkMessageType)
            .AddEventHandler<CrowCastRecoveryEventHandler>();

        builder.UseRecovery(MuleRecoveryMode.Scheduled);
        return builder.AddServices(services =>
        {
            var options = services.AddOptions<MuleCrowCastOptions>();
            if (configure is not null)
                options.Configure(configure);
            services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IValidateOptions<MuleCrowCastOptions>, MuleCrowCastOptionsValidator>());
            services.TryAddSingleton<CrowCastPendingWorkPublisher>();
            services.Replace(ServiceDescriptor.Singleton<IMulePendingWorkNotifier>(provider =>
                provider.GetRequiredService<CrowCastPendingWorkPublisher>()));
            services.AddSingleton<IHostedService>(provider =>
                provider.GetRequiredService<CrowCastPendingWorkPublisher>());
            services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IHostedService, CrowCastReconciliationService>());
        });
    }
}
