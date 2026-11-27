#pragma warning disable EF1001

namespace Mule.Scheduling.EntityFrameworkCore.Tests;

using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Mule.Scheduling;
using Mule.Scheduling.EntityFrameworkCore;
using Mule.Scheduling.EntityFrameworkCore.Internal;

public sealed class EntityFrameworkSchedulingRegistrationTests
{
    [Fact]
    public void RegistrationRequiresBuilderAndRegisteredDbContext()
    {
        Assert.Throws<ArgumentNullException>(() =>
            MuleSchedulingEntityFrameworkRegistrationExtensions.UseEntityFrameworkCore<TestDbContext>(null));

        var services = new ServiceCollection();
        var builder = new MuleSchedulingBuilder(services, new MuleTaskRegistry());
        Assert.Throws<InvalidOperationException>(() => builder.UseEntityFrameworkCore<TestDbContext>());
    }

    [Fact]
    public void RegistrationDecoratesAnOptionsInstanceAndReplacesStorage()
    {
        var services = new ServiceCollection();
        var options = new DbContextOptionsBuilder<TestDbContext>()
            .UseSqlite("Data Source=:memory:")
            .Options;
        services.AddSingleton(options);
        services.AddScoped<TestDbContext>();
        var builder = new MuleSchedulingBuilder(services, new MuleTaskRegistry());

        builder.UseEntityFrameworkCore<TestDbContext>();
        using var provider = services.BuildServiceProvider();

        var decorated = provider.GetRequiredService<DbContextOptions<TestDbContext>>();
        Assert.NotNull(decorated.FindExtension<MuleSchedulingDbContextOptionsExtension>());
        Assert.IsType<EntityFrameworkMuleSchedulingStorage<TestDbContext>>(
            provider.GetRequiredService<IMuleSchedulingStorage>());
    }

    [Fact]
    public void OptionsExtensionProvidesStableEfMetadataAndModelConfiguration()
    {
        var extension = new MuleSchedulingDbContextOptionsExtension(null);
        var other = new MuleSchedulingDbContextOptionsExtension(null);
        var services = new ServiceCollection();
        var options = new DbContextOptionsBuilder<TestDbContext>()
            .UseSqlite("Data Source=:memory:")
            .Options;
        var debug = new Dictionary<string, string>();

        extension.ApplyServices(services);
        extension.Validate(options);
        extension.Info.PopulateDebugInfo(debug);

        Assert.False(extension.Info.IsDatabaseProvider);
        Assert.Contains("Mule Scheduling", extension.Info.LogFragment);
        Assert.NotEqual(0, extension.Info.GetServiceProviderHashCode());
        Assert.Equal("1", debug["MuleScheduling"]);
        Assert.True(extension.Info.ShouldUseSameServiceProvider(other.Info));
        Assert.False(extension.Info.ShouldUseSameServiceProvider(
            options.Extensions.First(item => item.Info.IsDatabaseProvider).Info));
        Assert.Throws<ArgumentNullException>(() =>
            new EntityFrameworkMuleSchedulingStorage<TestDbContext>(null));
    }

    [Fact]
    public void RegistrationCanResolveAnOptionsImplementationType()
    {
        var services = new ServiceCollection();
        services.AddScoped<DbContextOptions<TestDbContext>, DerivedOptions>();
        services.AddScoped<TestDbContext>();
        var builder = new MuleSchedulingBuilder(services, new MuleTaskRegistry());

        builder.UseEntityFrameworkCore<TestDbContext>();
        using var provider = services.BuildServiceProvider();

        Assert.NotNull(provider.GetRequiredService<DbContextOptions<TestDbContext>>()
            .FindExtension<MuleSchedulingDbContextOptionsExtension>());
    }

    private sealed class TestDbContext(DbContextOptions<TestDbContext> options) : DbContext(options);

    private sealed class DerivedOptions : DbContextOptions<TestDbContext>;
}

#pragma warning restore EF1001
