namespace Mule.ControlPlane.Storage.EntityFrameworkCore;

using Microsoft.EntityFrameworkCore;

public sealed class ControlPlaneDbContext : DbContext
{
    private readonly Action<ControlPlaneEntityFrameworkOptions> _configureModel;

    public ControlPlaneDbContext(
        DbContextOptions<ControlPlaneDbContext> options,
        Action<ControlPlaneEntityFrameworkOptions> configureModel = null)
        : base(options)
        => _configureModel = configureModel;

    public DbSet<ControlPlaneStoredEvent> Events => Set<ControlPlaneStoredEvent>();
    public DbSet<ControlPlaneActionProjection> Actions => Set<ControlPlaneActionProjection>();
    public DbSet<ControlPlaneAgentRecord> Agents => Set<ControlPlaneAgentRecord>();
    public DbSet<ControlPlaneCommandRecord> Commands => Set<ControlPlaneCommandRecord>();
    public DbSet<ControlPlaneActivityBucket> Activity => Set<ControlPlaneActivityBucket>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
        => modelBuilder.UseMuleControlPlaneModel(_configureModel);
}
