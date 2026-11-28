namespace Mule.ExecutionPlans.EntityFrameworkCore.Tests;

using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Mule.Configuration;
using Mule.ExecutionPlans.EntityFrameworkCore.Internal;

public sealed class ExecutionPlanEntityFrameworkRegistrationTests
{
    [Fact]
    public void Registration_And_Model_Should_Validate_Arguments()
    {
        Assert.Throws<ArgumentNullException>(() => MuleExecutionPlansEntityFrameworkRegistrationExtensions
            .UseEntityFrameworkExecutionPlans<TestDbContext>(null));
        Assert.Throws<InvalidOperationException>(() => new ServiceCollection().AddMule(mule => mule
            .UseExecutionPlans()
            .UseEntityFrameworkExecutionPlans<TestDbContext>()));
        Assert.Throws<ArgumentNullException>(() => MuleExecutionPlansModelBuilderExtensions
            .UseMuleExecutionPlansModel(null));

        var model = new ModelBuilder().UseMuleExecutionPlansModel();
        Assert.NotNull(model.Model.FindEntityType(typeof(MuleExecutionPlan)));
        Assert.NotNull(model.Model.FindEntityType(typeof(MuleExecutionPlanStep)));
    }

    [Fact]
    public void Options_Extension_Should_Expose_Ef_Metadata()
    {
        Action<MuleExecutionPlansEntityFrameworkOptions> configure = options =>
            options.ConfigurePlans = _ => { };
        var extension = new MuleExecutionPlansDbContextOptionsExtension(configure);
        var info = extension.Info;
        var debug = new Dictionary<string, string>();
        info.PopulateDebugInfo(debug);

        Assert.Same(info, extension.Info);
        Assert.False(info.IsDatabaseProvider);
        Assert.Equal("using Mule Execution Plans ", info.LogFragment);
        Assert.NotEqual(0, info.GetServiceProviderHashCode());
        Assert.Equal("1", debug["MuleExecutionPlans"]);
        Assert.True(info.ShouldUseSameServiceProvider(new MuleExecutionPlansDbContextOptionsExtension(null).Info));
        Assert.False(info.ShouldUseSameServiceProvider(new DummyExtension().Info));
        extension.ApplyServices(new ServiceCollection());
        extension.Validate(new DbContextOptionsBuilder().Options);
        var model = new ModelBuilder();
        extension.ConfigureModel(model);
        Assert.NotNull(model.Model.FindEntityType(typeof(MuleExecutionPlan)));
    }

    [Fact]
    public async Task Registration_Should_Support_Options_Instance_And_Implementation_Type()
    {
        var instanceOptions = new DbContextOptionsBuilder<InstanceDbContext>()
            .UseSqlite("Data Source=:memory:")
            .Options;
        var instanceServices = new ServiceCollection();
        instanceServices.AddSingleton(instanceOptions);
        instanceServices.AddScoped<InstanceDbContext>();
        instanceServices.AddMule(mule => mule
            .UseExecutionPlans()
            .UseEntityFrameworkExecutionPlans<InstanceDbContext>());
        await using (var provider = instanceServices.BuildServiceProvider())
        using (var scope = provider.CreateScope())
            Assert.IsType<EntityFrameworkMuleExecutionPlanStore<InstanceDbContext>>(
                scope.ServiceProvider.GetRequiredService<IMuleExecutionPlanStore>());

        var typeServices = new ServiceCollection();
        typeServices.AddSingleton<DbContextOptions<TypeDbContext>, TypeDbContextOptions>();
        typeServices.AddScoped<TypeDbContext>();
        typeServices.AddMule(mule => mule
            .UseExecutionPlans()
            .UseEntityFrameworkExecutionPlans<TypeDbContext>());
        await using (var provider = typeServices.BuildServiceProvider())
        using (var scope = provider.CreateScope())
            Assert.IsType<EntityFrameworkMuleExecutionPlanStore<TypeDbContext>>(
                scope.ServiceProvider.GetRequiredService<IMuleExecutionPlanStore>());
    }

    private sealed class TestDbContext(DbContextOptions<TestDbContext> options) : DbContext(options);
    private sealed class InstanceDbContext(DbContextOptions<InstanceDbContext> options) : DbContext(options);
    private sealed class TypeDbContext(DbContextOptions<TypeDbContext> options) : DbContext(options);
    private sealed class TypeDbContextOptions : DbContextOptions<TypeDbContext>;

    private sealed class DummyExtension : IDbContextOptionsExtension
    {
        private DbContextOptionsExtensionInfo _info;
        public DbContextOptionsExtensionInfo Info => _info ??= new DummyInfo(this);
        public void ApplyServices(IServiceCollection services) { }
        public void Validate(IDbContextOptions options) { }

        private sealed class DummyInfo(IDbContextOptionsExtension extension) : DbContextOptionsExtensionInfo(extension)
        {
            public override bool IsDatabaseProvider => false;
            public override string LogFragment => string.Empty;
            public override int GetServiceProviderHashCode() => 0;
            public override void PopulateDebugInfo(IDictionary<string, string> debugInfo) { }
            public override bool ShouldUseSameServiceProvider(DbContextOptionsExtensionInfo other) => false;
        }
    }
}
