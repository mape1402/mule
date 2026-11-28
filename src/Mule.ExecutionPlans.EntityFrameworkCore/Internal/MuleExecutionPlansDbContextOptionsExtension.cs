namespace Mule.ExecutionPlans.EntityFrameworkCore.Internal;

using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Mule.EntityFrameworkCore;

internal sealed class MuleExecutionPlansDbContextOptionsExtension :
    IDbContextOptionsExtension,
    IMuleEntityFrameworkModelExtension
{
    private readonly Action<MuleExecutionPlansEntityFrameworkOptions> _configure;
    private DbContextOptionsExtensionInfo _info;

    public MuleExecutionPlansDbContextOptionsExtension(Action<MuleExecutionPlansEntityFrameworkOptions> configure)
        => _configure = configure;

    public DbContextOptionsExtensionInfo Info => _info ??= new ExtensionInfo(this);

    public void ApplyServices(IServiceCollection services) { }

    public void Validate(IDbContextOptions options) { }

    public void ConfigureModel(ModelBuilder modelBuilder)
        => modelBuilder.UseMuleExecutionPlansModel(_configure);

    private sealed class ExtensionInfo : DbContextOptionsExtensionInfo
    {
        private readonly MuleExecutionPlansDbContextOptionsExtension _extension;

        public ExtensionInfo(MuleExecutionPlansDbContextOptionsExtension extension) : base(extension)
            => _extension = extension;

        public override bool IsDatabaseProvider => false;
        public override string LogFragment => "using Mule Execution Plans ";
        public override int GetServiceProviderHashCode()
            => HashCode.Combine(typeof(MuleExecutionPlansDbContextOptionsExtension), _extension._configure?.GetHashCode() ?? 0);
        public override void PopulateDebugInfo(IDictionary<string, string> debugInfo)
            => debugInfo["MuleExecutionPlans"] = "1";
        public override bool ShouldUseSameServiceProvider(DbContextOptionsExtensionInfo other)
            => other is ExtensionInfo;
    }
}
