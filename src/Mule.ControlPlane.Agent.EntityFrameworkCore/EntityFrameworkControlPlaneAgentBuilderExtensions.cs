namespace Mule.ControlPlane.Agent;

using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Mule.ControlPlane.Agent.EntityFrameworkCore;
using Mule.EntityFrameworkCore;
using Mule.Lifecycle;

public static class EntityFrameworkControlPlaneAgentBuilderExtensions
{
    public static IControlPlaneAgentBuilder UseEntityFrameworkCoreJournal<TDbContext>(
        this IControlPlaneAgentBuilder builder)
        where TDbContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.Replace(ServiceDescriptor.Singleton<IControlPlaneJournal, EntityFrameworkControlPlaneJournal<TDbContext>>());
        builder.Services.Replace(ServiceDescriptor.Singleton<IMuleLifecycleObserver, PersistedControlPlaneLifecycleObserver>());
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IMuleEntityFrameworkInterceptor, ControlPlaneJournalSaveChangesInterceptor>());
        return builder;
    }
}
