namespace Microsoft.EntityFrameworkCore;

using Microsoft.EntityFrameworkCore.Storage.ValueConversion;
using Mule;
using Mule.ControlPlane.Storage.EntityFrameworkCore;

public static class ControlPlaneModelBuilderExtensions
{
    public static ModelBuilder UseMuleControlPlaneModel(
        this ModelBuilder modelBuilder,
        Action<ControlPlaneEntityFrameworkOptions> configure = null)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);
        var options = new ControlPlaneEntityFrameworkOptions();
        configure?.Invoke(options);
        var ulid = new ValueConverter<Ulid, string>(value => value.ToString(), value => Ulid.Parse(value));

        modelBuilder.Entity<ControlPlaneStoredEvent>(entity =>
        {
            entity.HasKey(x => x.EventId);
            entity.Property(x => x.EventId).HasConversion(ulid).HasMaxLength(26).ValueGeneratedNever();
            entity.Property(x => x.ServiceId).HasMaxLength(256).IsRequired();
            entity.Property(x => x.InstanceId).HasMaxLength(256).IsRequired();
            entity.Property(x => x.Environment).HasMaxLength(128).IsRequired();
            entity.Property(x => x.ApplicationVersion).HasMaxLength(128);
            entity.Property(x => x.PayloadType).HasMaxLength(256).IsRequired();
            entity.Property(x => x.Payload).IsRequired();
            entity.Property(x => x.ActionId).HasConversion(ulid).HasMaxLength(26).ValueGeneratedNever();
            entity.Property(x => x.ActionKey).HasMaxLength(256);
            entity.Property(x => x.Lane).HasMaxLength(128);
            entity.Property(x => x.CorrelationId).HasMaxLength(128);
            entity.HasIndex(x => new { x.ServiceId, x.Environment, x.InstanceId, x.Sequence }).IsUnique();
            entity.HasIndex(x => new { x.ServiceId, x.Environment, x.ActionId, x.OccurredOnUtc });
            entity.HasIndex(x => x.OccurredOnUtc);
            options.ConfigureEvents?.Invoke(entity);
        });

        modelBuilder.Entity<ControlPlaneActionProjection>(entity =>
        {
            entity.HasKey(x => new { x.ServiceId, x.Environment, x.ActionId });
            entity.Property(x => x.ServiceId).HasMaxLength(256);
            entity.Property(x => x.Environment).HasMaxLength(128);
            entity.Property(x => x.ActionId).HasConversion(ulid).HasMaxLength(26).ValueGeneratedNever();
            entity.Property(x => x.InstanceId).HasMaxLength(256);
            entity.Property(x => x.ActionKey).HasMaxLength(256).IsRequired();
            entity.Property(x => x.Lane).HasMaxLength(128);
            entity.Property(x => x.CorrelationId).HasMaxLength(128);
            entity.HasIndex(x => new { x.ServiceId, x.Environment, x.Status, x.UpdatedOnUtc });
            entity.HasIndex(x => new { x.ServiceId, x.Environment, x.Lane, x.Status });
            entity.HasIndex(x => new { x.ServiceId, x.Environment, x.ActionKey, x.Status });
            options.ConfigureActions?.Invoke(entity);
        });

        modelBuilder.Entity<ControlPlaneAgentRecord>(entity =>
        {
            entity.HasKey(x => new { x.ServiceId, x.Environment, x.InstanceId });
            entity.Property(x => x.ServiceId).HasMaxLength(256);
            entity.Property(x => x.Environment).HasMaxLength(128);
            entity.Property(x => x.InstanceId).HasMaxLength(256);
            entity.Property(x => x.ApplicationVersion).HasMaxLength(128);
            entity.HasIndex(x => x.LastSeenOnUtc);
            options.ConfigureAgents?.Invoke(entity);
        });

        modelBuilder.Entity<ControlPlaneCommandRecord>(entity =>
        {
            entity.HasKey(x => x.CommandId);
            entity.Property(x => x.CommandId).HasConversion(ulid).HasMaxLength(26).ValueGeneratedNever();
            entity.Property(x => x.ConcurrencyToken).HasConversion(ulid).HasMaxLength(26).IsConcurrencyToken().ValueGeneratedNever();
            entity.Property(x => x.DispatchToken).HasConversion(ulid).HasMaxLength(26).ValueGeneratedNever();
            entity.Property(x => x.ServiceId).HasMaxLength(256).IsRequired();
            entity.Property(x => x.Environment).HasMaxLength(128).IsRequired();
            entity.Property(x => x.TargetInstanceId).HasMaxLength(256);
            entity.Property(x => x.DispatchedInstanceId).HasMaxLength(256);
            entity.Property(x => x.PayloadType).HasMaxLength(256).IsRequired();
            entity.Property(x => x.Payload).IsRequired();
            entity.Property(x => x.RequestedBy).HasMaxLength(256);
            entity.Property(x => x.ErrorCode).HasMaxLength(128);
            entity.HasIndex(x => new { x.ServiceId, x.Environment, x.Status, x.CreatedOnUtc });
            options.ConfigureCommands?.Invoke(entity);
        });

        modelBuilder.Entity<ControlPlaneActivityBucket>(entity =>
        {
            entity.HasKey(x => new { x.ServiceId, x.Environment, x.BucketOnUtc });
            entity.Property(x => x.ServiceId).HasMaxLength(256);
            entity.Property(x => x.Environment).HasMaxLength(128);
            options.ConfigureActivity?.Invoke(entity);
        });

        return modelBuilder;
    }
}
