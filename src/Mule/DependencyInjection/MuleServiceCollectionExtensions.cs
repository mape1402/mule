namespace Microsoft.Extensions.DependencyInjection;

using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Mule;
using Mule.Cancellation;
using Mule.Configuration;
using Mule.Diagnostics;
using Mule.Dispatching;
using Mule.Lifecycle;
using Mule.Replay;

public static class MuleServiceCollectionExtensions
{
    public static IServiceCollection AddMule(
        this IServiceCollection services,
        Action<IMuleRegistrationBuilder> configure = null)
    {
        if (services == null)
            throw new ArgumentNullException(nameof(services));

        services.AddOptions<MuleSettings>();
        services.TryAddSingleton<IMuleSerializer, JsonMuleSerializer>();
        services.TryAddSingleton<IMulePayloadPipeline, DefaultMulePayloadPipeline>();
        services.TryAddSingleton<MuleRuntimeMetrics>();
        services.TryAddSingleton<MuleActionRegistry>();
        services.TryAddSingleton<IMuleActionRegistry>(provider => provider.GetRequiredService<MuleActionRegistry>());
        services.TryAddSingleton<IMuleDispatchQueue, ChannelMuleDispatchQueue>();
        services.TryAddSingleton<MuleActionExecutor>();
        services.TryAddSingleton<IMuleActionExecutor>(provider => provider.GetRequiredService<MuleActionExecutor>());
        services.TryAddSingleton<MuleSchedulerSignal>();
        services.TryAddSingleton<MuleExecutionKeyCoordinator>();
        services.TryAddSingleton<IMulePendingWorkNotifier, NoopMulePendingWorkNotifier>();
        services.TryAddSingleton<IMulePendingWorkActivator, MulePendingWorkActivator>();
        services.TryAddSingleton<IMuleCommitNotifier, AmbientTransactionMuleCommitNotifier>();
        services.TryAddSingleton<IMuleReplayCommitNotifier, AmbientTransactionMuleReplayCommitNotifier>();
        services.TryAddSingleton<IMuleLifecycleObserver, CompositeMuleLifecycleObserver>();
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddScoped<IMuleClient, MuleClient>();
        services.TryAddScoped<IMuleCancellationService, MuleCancellationService>();
        services.TryAddScoped<IMuleReplayService, MuleReplayService>();
        services.AddSingleton<IHostedService, MuleDispatcherHostedService>();
        services.AddSingleton<IHostedService, MuleReplayHostedService>();

        var registry = new MuleActionRegistry();

        if (configure != null)
            configure(new MuleRegistrationBuilder(services, registry));

        services.Replace(ServiceDescriptor.Singleton(registry));
        services.Replace(ServiceDescriptor.Singleton<IMuleActionRegistry>(registry));

        return services;
    }
}
