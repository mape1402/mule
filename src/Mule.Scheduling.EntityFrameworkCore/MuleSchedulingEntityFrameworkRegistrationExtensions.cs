namespace Mule.Scheduling;

using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Mule.Scheduling.EntityFrameworkCore;
using Mule.Scheduling.EntityFrameworkCore.Internal;

public static class MuleSchedulingEntityFrameworkRegistrationExtensions
{
    public static IMuleSchedulingBuilder UseEntityFrameworkCore<TDbContext>(this IMuleSchedulingBuilder builder)
        where TDbContext : DbContext
        => builder.UseEntityFrameworkCore<TDbContext>(null);

    public static IMuleSchedulingBuilder UseEntityFrameworkCore<TDbContext>(
        this IMuleSchedulingBuilder builder,
        Action<MuleSchedulingEntityFrameworkOptions> configure)
        where TDbContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(builder);
        DecorateOptions<TDbContext>(builder.Services, configure);
        builder.Services.Replace(ServiceDescriptor.Scoped<IMuleSchedulingStorage, EntityFrameworkMuleSchedulingStorage<TDbContext>>());
        return builder;
    }

    private static void DecorateOptions<TDbContext>(
        IServiceCollection services,
        Action<MuleSchedulingEntityFrameworkOptions> configure)
        where TDbContext : DbContext
    {
        var serviceType = typeof(DbContextOptions<TDbContext>);
        var descriptor = services.LastOrDefault(x => x.ServiceType == serviceType)
            ?? throw new InvalidOperationException($"DbContext '{typeof(TDbContext).Name}' must be registered before enabling Mule Scheduling EF storage.");
        services.Remove(descriptor);
        services.Add(new ServiceDescriptor(serviceType, provider =>
        {
            var options = ResolveOptions<TDbContext>(descriptor, provider);
            var optionsBuilder = new DbContextOptionsBuilder<TDbContext>(options);
            ((IDbContextOptionsBuilderInfrastructure)optionsBuilder)
                .AddOrUpdateExtension(new MuleSchedulingDbContextOptionsExtension(configure));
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
        if (descriptor.ImplementationType != null)
            return (DbContextOptions<TDbContext>)ActivatorUtilities.CreateInstance(provider, descriptor.ImplementationType);
        throw new InvalidOperationException($"Unable to resolve DbContextOptions for '{typeof(TDbContext).Name}'.");
    }
}
