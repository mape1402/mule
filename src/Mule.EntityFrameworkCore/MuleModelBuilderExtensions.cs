namespace Mule.EntityFrameworkCore;

using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage.ValueConversion;

public static class MuleModelBuilderExtensions
{
    public static ModelBuilder UseMuleModel(
        this ModelBuilder modelBuilder,
        Action<MuleEntityFrameworkOptions> configure = null)
    {
        if (modelBuilder == null)
            throw new ArgumentNullException(nameof(modelBuilder));

        var actionKeyConverter = new ValueConverter<ActionKey, string>(
            key => key.Value,
            value => ActionKey.From(value));
        var tenantKeyConverter = new ValueConverter<TenantKey, string>(
            key => key.Value,
            value => TenantKey.From(value));
        var resourceKeyConverter = new ValueConverter<ResourceKey, string>(
            key => key.Value,
            value => ResourceKey.From(value));
        var ulidConverter = new ValueConverter<Ulid, string>(
            id => id.ToString(),
            value => Ulid.Parse(value));
        var options = new MuleEntityFrameworkOptions();
        configure?.Invoke(options);

        modelBuilder.Entity<DurableAction>(entity =>
        {
            entity.HasKey(x => x.Id);
            entity.Property(x => x.Id)
                .HasConversion(ulidConverter)
                .HasMaxLength(26)
                .IsRequired()
                .ValueGeneratedNever();
            entity.Property(x => x.ConcurrencyToken)
                .HasConversion(ulidConverter)
                .HasMaxLength(26)
                .IsConcurrencyToken()
                .IsRequired()
                .ValueGeneratedNever();
            entity.Property(x => x.Key)
                .HasConversion(actionKeyConverter)
                .HasMaxLength(256)
                .IsRequired();
            entity.Property(x => x.Lane)
                .HasMaxLength(128)
                .IsRequired();
            entity.Property(x => x.Payload).IsRequired();
            entity.Property(x => x.PayloadType).HasMaxLength(512).IsRequired();
            entity.Property(x => x.PayloadVersion).IsRequired();
            entity.Property(x => x.Tenant).HasConversion(tenantKeyConverter).HasMaxLength(128);
            entity.Property(x => x.Resource).HasConversion(resourceKeyConverter).HasMaxLength(128);
            entity.Property(x => x.DeadlineOnUtc);
            entity.Property(x => x.Metadata);
            entity.Property(x => x.CorrelationId).HasMaxLength(128);
            entity.Property(x => x.DeduplicationKey).HasMaxLength(256);
            entity.Property(x => x.Status).IsRequired();
            entity.Property(x => x.PendingReason).IsRequired();
            entity.Property(x => x.DeferralReasonCode).HasMaxLength(128);
            entity.Property(x => x.LastError);
            entity.Property(x => x.StartedOnUtc);
            entity.Property(x => x.CancelledOnUtc);
            entity.Property(x => x.TerminalOnUtc);
            entity.HasIndex(x => new { x.Lane, x.Status, x.NextAttemptOnUtc, x.CreatedOnUtc });
            entity.HasIndex(x => new { x.Tenant, x.Status, x.NextAttemptOnUtc, x.CreatedOnUtc });
            entity.HasIndex(x => new { x.Resource, x.Status, x.NextAttemptOnUtc, x.CreatedOnUtc });
            entity.HasIndex(x => new { x.Status, x.PendingReason, x.NextAttemptOnUtc });
            entity.HasIndex(x => new { x.Status, x.LockedOnUtc });
            entity.HasIndex(x => new { x.Status, x.CompletedOnUtc });
            entity.HasIndex(x => new { x.Status, x.TerminalOnUtc, x.Id });
            entity.HasIndex(x => new { x.Lane, x.Status, x.TerminalOnUtc, x.Id });
            entity.HasIndex(x => new { x.Key, x.DeduplicationKey });

            foreach (var actionConfiguration in options.ActionConfigurations)
                actionConfiguration(entity);
        });

        modelBuilder.Entity<MuleReplay>(entity =>
        {
            entity.HasKey(x => x.RequestId);
            entity.Property(x => x.RequestId)
                .HasConversion(ulidConverter)
                .HasMaxLength(26)
                .IsRequired()
                .ValueGeneratedNever();
            entity.Property(x => x.ConcurrencyToken)
                .HasConversion(ulidConverter)
                .HasMaxLength(26)
                .IsConcurrencyToken()
                .IsRequired()
                .ValueGeneratedNever();
            entity.Property(x => x.SourceActionId).HasConversion(ulidConverter).HasMaxLength(26).IsRequired();
            entity.Property(x => x.ReplayRootActionId).HasConversion(ulidConverter).HasMaxLength(26).IsRequired();
            entity.Property(x => x.ReplayActionId).HasConversion(ulidConverter).HasMaxLength(26).IsRequired();
            entity.Property(x => x.BranchId).HasConversion(ulidConverter).HasMaxLength(26).IsRequired();
            entity.Property(x => x.LockToken).HasConversion(ulidConverter).HasMaxLength(26).IsRequired();
            entity.Property(x => x.ActionKey).HasConversion(actionKeyConverter).HasMaxLength(256).IsRequired();
            entity.Property(x => x.Lane).HasMaxLength(128).IsRequired();
            entity.Property(x => x.CorrelationId).HasMaxLength(128);
            entity.Property(x => x.OriginalDeduplicationKey).HasMaxLength(256);
            entity.Property(x => x.RequestedBy).HasMaxLength(256);
            entity.Property(x => x.Reason);
            entity.Property(x => x.Metadata);
            entity.Property(x => x.LastError);
            entity.Property(x => x.CancelledOnUtc);
            entity.HasIndex(x => x.ReplayActionId).IsUnique();
            entity.HasIndex(x => new { x.SourceActionId, x.BranchId }).IsUnique();
            entity.HasIndex(x => new { x.Status, x.ScheduleOnUtc, x.NextAttemptOnUtc });
            entity.HasIndex(x => new { x.Status, x.LockedOnUtc });

            foreach (var replayConfiguration in options.ReplayConfigurations)
                replayConfiguration(entity);
        });

        modelBuilder.Entity<MuleLifecycleJournalEntry>(entity =>
        {
            entity.HasKey(x => x.EventId);
            entity.Property(x => x.EventId)
                .HasConversion(ulidConverter)
                .HasMaxLength(26)
                .IsRequired()
                .ValueGeneratedNever();
            entity.Property(x => x.ActionId).HasConversion(ulidConverter).HasMaxLength(26).ValueGeneratedNever();
            entity.Property(x => x.ServiceId).HasMaxLength(256).IsRequired();
            entity.Property(x => x.Environment).HasMaxLength(128).IsRequired();
            entity.Property(x => x.InstanceId).HasMaxLength(256).IsRequired();
            entity.Property(x => x.ApplicationVersion).HasMaxLength(128);
            entity.Property(x => x.PayloadType).HasMaxLength(256);
            entity.Property(x => x.ActionKey).HasMaxLength(256);
            entity.Property(x => x.Lane).HasMaxLength(128);
            entity.Property(x => x.CorrelationId).HasMaxLength(128);
            entity.Property(x => x.Payload).IsRequired();
            entity.HasIndex(x => new { x.ServiceId, x.Environment, x.InstanceId, x.Sequence }).IsUnique();
            entity.HasIndex(x => new { x.OccurredOnUtc, x.EventId });

            foreach (var journalConfiguration in options.LifecycleJournalConfigurations)
                journalConfiguration(entity);
        });

        return modelBuilder;
    }
}
