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
        var nullableUlid = new ValueConverter<Ulid?, string>(
            value => value.HasValue ? value.Value.ToString() : null,
            value => string.IsNullOrWhiteSpace(value) ? null : Ulid.Parse(value));
        var timestamp = new ValueConverter<DateTimeOffset, long>(
            value => value.ToUnixTimeMilliseconds(),
            value => DateTimeOffset.FromUnixTimeMilliseconds(value));
        var nullableTimestamp = new ValueConverter<DateTimeOffset?, long?>(
            value => value.HasValue ? value.Value.ToUnixTimeMilliseconds() : null,
            value => value.HasValue ? DateTimeOffset.FromUnixTimeMilliseconds(value.Value) : null);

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
            entity.Property(x => x.OccurredOnUtc).HasConversion(timestamp);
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
            entity.Property(x => x.Tenant).HasMaxLength(128);
            entity.Property(x => x.Resource).HasMaxLength(128);
            entity.Property(x => x.ReplayOfActionId).HasConversion(nullableUlid).HasMaxLength(26);
            entity.Property(x => x.ReplayRootActionId).HasConversion(nullableUlid).HasMaxLength(26);
            entity.Property(x => x.ReplayActionId).HasConversion(nullableUlid).HasMaxLength(26);
            entity.Property(x => x.CreatedOnUtc).HasConversion(timestamp);
            entity.Property(x => x.UpdatedOnUtc).HasConversion(timestamp);
            entity.Property(x => x.NextAttemptOnUtc).HasConversion(nullableTimestamp);
            entity.Property(x => x.TerminalOnUtc).HasConversion(nullableTimestamp);
            entity.HasIndex(x => new { x.ServiceId, x.Environment, x.Status, x.UpdatedOnUtc });
            entity.HasIndex(x => new { x.ServiceId, x.Environment, x.Lane, x.Status });
            entity.HasIndex(x => new { x.ServiceId, x.Environment, x.ActionKey, x.Status });
            entity.HasIndex(x => new { x.Tenant, x.Status, x.UpdatedOnUtc });
            entity.HasIndex(x => new { x.Tenant, x.Resource, x.Status });
            entity.HasIndex(x => x.ReplayOfActionId);
            entity.HasIndex(x => x.ReplayRootActionId);
            entity.HasIndex(x => x.ReplayActionId);
            options.ConfigureActions?.Invoke(entity);
        });

        modelBuilder.Entity<ControlPlaneAgentRecord>(entity =>
        {
            entity.HasKey(x => new { x.ServiceId, x.Environment, x.InstanceId });
            entity.Property(x => x.ServiceId).HasMaxLength(256);
            entity.Property(x => x.Environment).HasMaxLength(128);
            entity.Property(x => x.InstanceId).HasMaxLength(256);
            entity.Property(x => x.ApplicationVersion).HasMaxLength(128);
            entity.Property(x => x.LastSeenOnUtc).HasConversion(timestamp);
            entity.Property(x => x.OldestJournalEntryOnUtc).HasConversion(nullableTimestamp);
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
            entity.Property(x => x.CreatedOnUtc).HasConversion(timestamp);
            entity.Property(x => x.ExpiresOnUtc).HasConversion(nullableTimestamp);
            entity.Property(x => x.DispatchedOnUtc).HasConversion(nullableTimestamp);
            entity.Property(x => x.LeaseExpiresOnUtc).HasConversion(nullableTimestamp);
            entity.Property(x => x.ResultOnUtc).HasConversion(nullableTimestamp);
            entity.HasIndex(x => new { x.ServiceId, x.Environment, x.Status, x.CreatedOnUtc });
            options.ConfigureCommands?.Invoke(entity);
        });

        modelBuilder.Entity<ControlPlaneActivityBucket>(entity =>
        {
            entity.HasKey(x => new { x.ServiceId, x.Environment, x.BucketOnUtc });
            entity.Property(x => x.ServiceId).HasMaxLength(256);
            entity.Property(x => x.Environment).HasMaxLength(128);
            entity.Property(x => x.BucketOnUtc).HasConversion(timestamp);
            options.ConfigureActivity?.Invoke(entity);
        });

        return modelBuilder;
    }
}
