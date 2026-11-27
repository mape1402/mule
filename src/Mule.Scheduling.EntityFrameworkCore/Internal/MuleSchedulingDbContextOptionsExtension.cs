namespace Mule.Scheduling.EntityFrameworkCore.Internal;

using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Mule.EntityFrameworkCore;

internal sealed class MuleSchedulingDbContextOptionsExtension :
    IDbContextOptionsExtension,
    IMuleEntityFrameworkModelExtension
{
    private readonly Action<MuleSchedulingEntityFrameworkOptions> _configure;
    private DbContextOptionsExtensionInfo _info;

    public MuleSchedulingDbContextOptionsExtension(Action<MuleSchedulingEntityFrameworkOptions> configure)
        => _configure = configure;

    public DbContextOptionsExtensionInfo Info => _info ??= new ExtensionInfo(this);

    public void ApplyServices(IServiceCollection services)
    {
    }

    public void Validate(IDbContextOptions options)
    {
    }

    public void ConfigureModel(ModelBuilder modelBuilder)
        => modelBuilder.UseMuleSchedulingModel(_configure);

    private sealed class ExtensionInfo : DbContextOptionsExtensionInfo
    {
        private readonly MuleSchedulingDbContextOptionsExtension _extension;

        public ExtensionInfo(MuleSchedulingDbContextOptionsExtension extension) : base(extension)
            => _extension = extension;

        public override bool IsDatabaseProvider => false;
        public override string LogFragment => "using Mule Scheduling ";
        public override int GetServiceProviderHashCode()
            => HashCode.Combine(typeof(MuleSchedulingDbContextOptionsExtension), _extension._configure?.GetHashCode() ?? 0);
        public override void PopulateDebugInfo(IDictionary<string, string> debugInfo) => debugInfo["MuleScheduling"] = "1";
        public override bool ShouldUseSameServiceProvider(DbContextOptionsExtensionInfo other) => other is ExtensionInfo;
    }
}
