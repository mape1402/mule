namespace Mule.Results.EntityFrameworkCore.Internal;

using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Mule.EntityFrameworkCore;

internal sealed class MuleResultsDbContextOptionsExtension :
    IDbContextOptionsExtension,
    IMuleEntityFrameworkModelExtension
{
    private readonly Action<MuleResultsEntityFrameworkOptions> _configure;
    private DbContextOptionsExtensionInfo _info;

    public MuleResultsDbContextOptionsExtension(Action<MuleResultsEntityFrameworkOptions> configure)
        => _configure = configure;

    public DbContextOptionsExtensionInfo Info => _info ??= new ExtensionInfo(this);

    public void ApplyServices(IServiceCollection services) { }

    public void Validate(IDbContextOptions options) { }

    public void ConfigureModel(ModelBuilder modelBuilder)
        => modelBuilder.UseMuleResultsModel(_configure);

    private sealed class ExtensionInfo : DbContextOptionsExtensionInfo
    {
        private readonly MuleResultsDbContextOptionsExtension _extension;

        public ExtensionInfo(MuleResultsDbContextOptionsExtension extension) : base(extension)
            => _extension = extension;

        public override bool IsDatabaseProvider => false;
        public override string LogFragment => "using Mule Results ";
        public override int GetServiceProviderHashCode()
            => HashCode.Combine(typeof(MuleResultsDbContextOptionsExtension), _extension._configure?.GetHashCode() ?? 0);
        public override void PopulateDebugInfo(IDictionary<string, string> debugInfo) => debugInfo["MuleResults"] = "1";
        public override bool ShouldUseSameServiceProvider(DbContextOptionsExtensionInfo other) => other is ExtensionInfo;
    }
}
