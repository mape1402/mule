namespace Mule.Configuration;

using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Mule.ExecutionPlans;
using Mule.ExecutionPlans.EntityFrameworkCore;
using Mule.ExecutionPlans.EntityFrameworkCore.Internal;

public static class MuleExecutionPlansEntityFrameworkRegistrationExtensions
{
    public static IMuleRegistrationBuilder UseEntityFrameworkExecutionPlans<TDbContext>(
        this IMuleRegistrationBuilder builder,
        Action<MuleExecutionPlansEntityFrameworkOptions> configure = null)
        where TDbContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.AddServices(services =>
        {
            DecorateOptions<TDbContext>(services, configure);
            services.Replace(ServiceDescriptor.Scoped<IMuleExecutionPlanStore,
                EntityFrameworkMuleExecutionPlanStore<TDbContext>>());
        });
    }

    private static void DecorateOptions<TDbContext>(
        IServiceCollection services,
        Action<MuleExecutionPlansEntityFrameworkOptions> configure)
        where TDbContext : DbContext
    {
        var serviceType = typeof(DbContextOptions<TDbContext>);
        var descriptor = services.LastOrDefault(x => x.ServiceType == serviceType)
            ?? throw new InvalidOperationException(
                $"DbContext '{typeof(TDbContext).Name}' must be registered before enabling Mule Execution Plans EF storage.");
        services.Remove(descriptor);
        services.Add(new ServiceDescriptor(serviceType, provider =>
        {
            var options = ResolveOptions<TDbContext>(descriptor, provider);
            var optionsBuilder = new DbContextOptionsBuilder<TDbContext>(options);
            ((IDbContextOptionsBuilderInfrastructure)optionsBuilder)
                .AddOrUpdateExtension(new MuleExecutionPlansDbContextOptionsExtension(configure));
            return optionsBuilder.Options;
        }, descriptor.Lifetime));
    }

    private static DbContextOptions<TDbContext> ResolveOptions<TDbContext>(
        ServiceDescriptor descriptor,
        IServiceProvider provider)
        where TDbContext : DbContext
    {
        if (descriptor.ImplementationInstance is DbContextOptions<TDbContext> instance) return instance;
        if (descriptor.ImplementationFactory != null)
            return (DbContextOptions<TDbContext>)descriptor.ImplementationFactory(provider);
        return (DbContextOptions<TDbContext>)ActivatorUtilities.CreateInstance(provider, descriptor.ImplementationType!);
    }
}
