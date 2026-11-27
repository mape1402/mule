namespace Mule.Results.EntityFrameworkCore.Tests;

using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Mule.Configuration;
using Mule.Results.EntityFrameworkCore.Internal;

public sealed class MuleResultsEntityFrameworkTests : IAsyncLifetime
{
    private readonly SqliteConnection _connection = new("Data Source=MuleResultsTests;Mode=Memory;Cache=Shared");
    private ServiceProvider _provider;

    public async Task InitializeAsync()
    {
        await _connection.OpenAsync();
        var services = new ServiceCollection();
        services.AddDbContext<TestDbContext>(options => options.UseSqlite(_connection));
        services.AddMule(mule => mule
            .UseEntityFrameworkCore<TestDbContext>()
            .UseResults()
            .UseEntityFrameworkResults<TestDbContext>(options =>
            {
                options.ConfigureResults = entity => entity.Property(x => x.ResultType).HasMaxLength(200);
                options.ConfigureProgress = entity => entity.Property(x => x.Message).HasMaxLength(300);
            }));
        _provider = services.BuildServiceProvider();
        await using var scope = _provider.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<TestDbContext>().Database.EnsureCreatedAsync();
    }

    public async Task DisposeAsync()
    {
        if (_provider != null) await _provider.DisposeAsync();
        await _connection.DisposeAsync();
    }

    [Fact]
    public async Task Model_Should_Compose_And_Allow_Host_Overrides()
    {
        await using var scope = _provider.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<TestDbContext>();
        var result = context.Model.FindEntityType(typeof(MuleActionResult));
        var progress = context.Model.FindEntityType(typeof(MuleActionProgress));

        Assert.Equal(200, result.FindProperty(nameof(MuleActionResult.ResultType)).GetMaxLength());
        Assert.Equal(300, progress.FindProperty(nameof(MuleActionProgress.Message)).GetMaxLength());
        Assert.True(progress.GetIndexes().Single(index => index.Properties.Count == 2).IsUnique);
        Assert.NotNull(context.Model.FindEntityType(typeof(DurableAction)));
    }

    [Fact]
    public async Task Storage_Should_Persist_Progress_And_Upsert_Results()
    {
        await using var scope = _provider.CreateAsyncScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleResultsStorage>();
        var actionId = Ulid.NewUlid();
        var first = await storage.AddProgressAsync(Progress(actionId, "first"));
        var second = await storage.AddProgressAsync(Progress(actionId, "second"));
        var created = DateTimeOffset.UtcNow.AddMinutes(-1);
        await storage.UpsertResultAsync(Result(actionId, "one", created));
        var updated = await storage.UpsertResultAsync(Result(actionId, "two", DateTimeOffset.UtcNow));

        Assert.Equal(1, first.Sequence);
        Assert.Equal(2, second.Sequence);
        Assert.Equal(["first", "second"], (await storage.GetProgressAsync(actionId)).Select(x => x.Message));
        Assert.Equal("two", (await storage.GetResultAsync(actionId)).Payload);
        Assert.Equal(created.ToUnixTimeMilliseconds(), updated.CreatedOnUtc.ToUnixTimeMilliseconds());
        Assert.Null(await storage.GetResultAsync(Ulid.NewUlid()));
        Assert.Empty(await storage.GetProgressAsync(Ulid.NewUlid()));
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await storage.AddProgressAsync(null));
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await storage.UpsertResultAsync(null));
    }

    [Fact]
    public void Registration_And_Model_Should_Validate_Arguments()
    {
        Assert.Throws<ArgumentNullException>(() => MuleResultsEntityFrameworkRegistrationExtensions
            .UseEntityFrameworkResults<TestDbContext>(null));
        Assert.Throws<InvalidOperationException>(() => new ServiceCollection().AddMule(mule => mule
            .UseResults()
            .UseEntityFrameworkResults<TestDbContext>()));
        Assert.Throws<ArgumentNullException>(() => MuleResultsModelBuilderExtensions.UseMuleResultsModel(null));
        Assert.Throws<ArgumentNullException>(() => new EntityFrameworkMuleResultsStorage<TestDbContext>(null));

        var defaultModel = new ModelBuilder().UseMuleResultsModel();
        Assert.NotNull(defaultModel.Model.FindEntityType(typeof(MuleActionResult)));
    }

    [Fact]
    public void Options_Extension_Should_Expose_Ef_Metadata()
    {
        Action<MuleResultsEntityFrameworkOptions> configure = options =>
            options.ConfigureResults = _ => { };
        var extension = new MuleResultsDbContextOptionsExtension(configure);
        var info = extension.Info;
        var debug = new Dictionary<string, string>();
        info.PopulateDebugInfo(debug);

        Assert.Same(info, extension.Info);
        Assert.False(info.IsDatabaseProvider);
        Assert.Equal("using Mule Results ", info.LogFragment);
        Assert.NotEqual(0, info.GetServiceProviderHashCode());
        Assert.Equal("1", debug["MuleResults"]);
        Assert.True(info.ShouldUseSameServiceProvider(new MuleResultsDbContextOptionsExtension(null).Info));
        Assert.False(info.ShouldUseSameServiceProvider(new DummyExtension().Info));
        extension.ApplyServices(new ServiceCollection());
        extension.Validate(new DbContextOptionsBuilder().Options);
        var model = new ModelBuilder();
        extension.ConfigureModel(model);
        Assert.NotNull(model.Model.FindEntityType(typeof(MuleActionResult)));
    }

    [Fact]
    public async Task Registration_Should_Support_Existing_Options_Instance()
    {
        var options = new DbContextOptionsBuilder<InstanceDbContext>()
            .UseSqlite("Data Source=:memory:")
            .Options;
        var services = new ServiceCollection();
        services.AddSingleton(options);
        services.AddScoped<InstanceDbContext>();
        services.AddMule(mule => mule
            .UseResults()
            .UseEntityFrameworkResults<InstanceDbContext>());
        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        Assert.IsType<EntityFrameworkMuleResultsStorage<InstanceDbContext>>(
            scope.ServiceProvider.GetRequiredService<IMuleResultsStorage>());
    }

    [Fact]
    public async Task Registration_Should_Support_Options_Implementation_Type()
    {
        var services = new ServiceCollection();
        services.AddSingleton<DbContextOptions<TypeDbContext>, TypeDbContextOptions>();
        services.AddScoped<TypeDbContext>();
        services.AddMule(mule => mule
            .UseResults()
            .UseEntityFrameworkResults<TypeDbContext>());
        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        Assert.IsType<EntityFrameworkMuleResultsStorage<TypeDbContext>>(
            scope.ServiceProvider.GetRequiredService<IMuleResultsStorage>());
    }

    private static MuleActionProgress Progress(Ulid actionId, string message) => new()
    {
        ActionId = actionId,
        Message = message,
        ProgressType = typeof(string).AssemblyQualifiedName,
        Payload = $"\"{message}\"",
        OccurredOnUtc = DateTimeOffset.UtcNow
    };

    private static MuleActionResult Result(Ulid actionId, string payload, DateTimeOffset created) => new()
    {
        ActionId = actionId,
        ResultType = typeof(string).AssemblyQualifiedName,
        Payload = payload,
        CreatedOnUtc = created,
        UpdatedOnUtc = DateTimeOffset.UtcNow
    };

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
