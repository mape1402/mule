namespace Mule.Scheduling.EntityFrameworkCore;

using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage.ValueConversion;

public static class MuleSchedulingModelBuilderExtensions
{
    public static ModelBuilder UseMuleSchedulingModel(
        this ModelBuilder modelBuilder,
        Action<MuleSchedulingEntityFrameworkOptions> configure = null)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);
        var options = new MuleSchedulingEntityFrameworkOptions();
        configure?.Invoke(options);
        var ulid = new ValueConverter<Ulid, string>(value => value.ToString(), value => Ulid.Parse(value));
        var taskName = new ValueConverter<MuleTaskName, string>(value => value.Value, value => MuleTaskName.From(value));
        var taskKey = new ValueConverter<MuleTaskKey, string>(value => value.Value, value => MuleTaskKey.From(value));
        var tenant = new ValueConverter<TenantKey?, string>(
            value => value.HasValue ? value.Value.Value : null,
            value => string.IsNullOrWhiteSpace(value) ? null : TenantKey.From(value));
        var resource = new ValueConverter<ResourceKey?, string>(
            value => value.HasValue ? value.Value.Value : null,
            value => string.IsNullOrWhiteSpace(value) ? null : ResourceKey.From(value));
        var utcTicks = new ValueConverter<DateTimeOffset, long>(
            value => value.UtcTicks,
            value => new DateTimeOffset(value, TimeSpan.Zero));

        modelBuilder.Entity<MuleSchedule>(entity =>
        {
            entity.HasKey(x => x.Id);
            entity.Property(x => x.Id).HasConversion(ulid).HasMaxLength(26).ValueGeneratedNever();
            entity.Property(x => x.ConcurrencyToken).HasConversion(ulid).HasMaxLength(26).IsConcurrencyToken().ValueGeneratedNever();
            entity.Property(x => x.Name).HasConversion(taskName).HasMaxLength(256).IsRequired();
            entity.Property(x => x.TaskKey).HasConversion(taskKey).HasMaxLength(256).IsRequired();
            entity.Property(x => x.Request);
            entity.Property(x => x.Cron).HasMaxLength(256).IsRequired();
            entity.Property(x => x.TimeZone).HasMaxLength(128).IsRequired();
            entity.Property(x => x.Lane).HasMaxLength(128).IsRequired();
            entity.Property(x => x.Tenant).HasConversion(tenant).HasMaxLength(128);
            entity.Property(x => x.Resource).HasConversion(resource).HasMaxLength(128);
            entity.Property(x => x.ClaimOwner).HasMaxLength(256);
            entity.Property(x => x.ClaimToken).HasConversion(ulid).HasMaxLength(26);
            entity.Property(x => x.StartsOnUtc).HasConversion(utcTicks);
            entity.Property(x => x.EndsOnUtc).HasConversion(utcTicks);
            entity.Property(x => x.NextOccurrenceOnUtc).HasConversion(utcTicks);
            entity.Property(x => x.ClaimExpiresOnUtc).HasConversion(utcTicks);
            entity.Property(x => x.CreatedOnUtc).HasConversion(utcTicks);
            entity.Property(x => x.UpdatedOnUtc).HasConversion(utcTicks);
            entity.HasIndex(x => x.Name).IsUnique();
            entity.HasIndex(x => new { x.Status, x.NextOccurrenceOnUtc, x.ClaimExpiresOnUtc });
            entity.HasIndex(x => new { x.Tenant, x.Status, x.NextOccurrenceOnUtc });
            foreach (var callback in options.ScheduleConfigurations) callback(entity);
        });

        modelBuilder.Entity<MuleTaskOccurrence>(entity =>
        {
            entity.HasKey(x => x.Id);
            entity.Property(x => x.Id).HasConversion(ulid).HasMaxLength(26).ValueGeneratedNever();
            entity.Property(x => x.ConcurrencyToken).HasConversion(ulid).HasMaxLength(26).IsConcurrencyToken().ValueGeneratedNever();
            entity.Property(x => x.ScheduleId).HasConversion(ulid).HasMaxLength(26);
            entity.Property(x => x.Name).HasConversion(taskName).HasMaxLength(256).IsRequired();
            entity.Property(x => x.TaskKey).HasConversion(taskKey).HasMaxLength(256).IsRequired();
            entity.Property(x => x.Request);
            entity.Property(x => x.Lane).HasMaxLength(128).IsRequired();
            entity.Property(x => x.Tenant).HasConversion(tenant).HasMaxLength(128);
            entity.Property(x => x.Resource).HasConversion(resource).HasMaxLength(128);
            entity.Property(x => x.CorrelationId).HasMaxLength(256);
            entity.Property(x => x.ActionId).HasConversion(ulid).HasMaxLength(26);
            entity.Property(x => x.ClaimOwner).HasMaxLength(256);
            entity.Property(x => x.ClaimToken).HasConversion(ulid).HasMaxLength(26);
            entity.Property(x => x.ScheduledOnUtc).HasConversion(utcTicks);
            entity.Property(x => x.NotBeforeUtc).HasConversion(utcTicks);
            entity.Property(x => x.ClaimExpiresOnUtc).HasConversion(utcTicks);
            entity.Property(x => x.CreatedOnUtc).HasConversion(utcTicks);
            entity.Property(x => x.UpdatedOnUtc).HasConversion(utcTicks);
            entity.Property(x => x.CompletedOnUtc).HasConversion(utcTicks);
            entity.HasIndex(x => x.Name).IsUnique();
            entity.HasIndex(x => new { x.Status, x.NotBeforeUtc, x.ClaimExpiresOnUtc });
            entity.HasIndex(x => new { x.ScheduleId, x.Status, x.ScheduledOnUtc });
            entity.HasIndex(x => new { x.Tenant, x.Status, x.NotBeforeUtc });
            entity.HasIndex(x => x.ActionId);
            foreach (var callback in options.OccurrenceConfigurations) callback(entity);
        });

        return modelBuilder;
    }
}
