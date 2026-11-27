namespace Mule.Configuration;

using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Mule.Results;
using Mule.Results.EntityFrameworkCore;
using Mule.Results.EntityFrameworkCore.Internal;

public static class MuleResultsEntityFrameworkRegistrationExtensions
{
    public static IMuleRegistrationBuilder UseEntityFrameworkResults<TDbContext>(
        this IMuleRegistrationBuilder builder,
        Action<MuleResultsEntityFrameworkOptions> configure = null)
        where TDbContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.AddServices(services =>
        {
            DecorateOptions<TDbContext>(services, configure);
            services.Replace(ServiceDescriptor.Scoped<IMuleResultsStorage, EntityFrameworkMuleResultsStorage<TDbContext>>());
        });
    }

    private static void DecorateOptions<TDbContext>(
        IServiceCollection services,
        Action<MuleResultsEntityFrameworkOptions> configure)
        where TDbContext : DbContext
    {
        var serviceType = typeof(DbContextOptions<TDbContext>);
        var descriptor = services.LastOrDefault(x => x.ServiceType == serviceType)
            ?? throw new InvalidOperationException($"DbContext '{typeof(TDbContext).Name}' must be registered before enabling Mule Results EF storage.");
        services.Remove(descriptor);
        services.Add(new ServiceDescriptor(serviceType, provider =>
        {
            var options = ResolveOptions<TDbContext>(descriptor, provider);
            var optionsBuilder = new DbContextOptionsBuilder<TDbContext>(options);
            ((IDbContextOptionsBuilderInfrastructure)optionsBuilder)
                .AddOrUpdateExtension(new MuleResultsDbContextOptionsExtension(configure));
            return optionsBuilder.Options;
        }, descriptor.Lifetime));
    }

    private static DbContextOptions<TDbContext> ResolveOptions<TDbContext>(
        ServiceDescriptor descriptor,
        IServiceProvider provider)
        where TDbContext : DbContext
    {
        if (descriptor.ImplementationInstance is DbContextOptions<TDbContext> instance) return instance;
        if (descriptor.ImplementationFactory != null) return (DbContextOptions<TDbContext>)descriptor.ImplementationFactory(provider);
        return (DbContextOptions<TDbContext>)ActivatorUtilities.CreateInstance(provider, descriptor.ImplementationType!);
    }
}
