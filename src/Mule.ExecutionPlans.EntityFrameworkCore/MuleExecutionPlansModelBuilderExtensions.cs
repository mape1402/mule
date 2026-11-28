namespace Microsoft.EntityFrameworkCore;

using Microsoft.EntityFrameworkCore.Storage.ValueConversion;
using Mule;
using Mule.ExecutionPlans;
using Mule.ExecutionPlans.EntityFrameworkCore;

public static class MuleExecutionPlansModelBuilderExtensions
{
    public static ModelBuilder UseMuleExecutionPlansModel(
        this ModelBuilder modelBuilder,
        Action<MuleExecutionPlansEntityFrameworkOptions> configure = null)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);
        var options = new MuleExecutionPlansEntityFrameworkOptions();
        configure?.Invoke(options);
        var ulid = new ValueConverter<Ulid, string>(value => value.ToString(), value => Ulid.Parse(value));
        var planKey = new ValueConverter<ExecutionPlanKey, string>(value => value.Value, value => ExecutionPlanKey.From(value));
        var stepKey = new ValueConverter<ExecutionPlanStepKey, string>(value => value.Value, value => ExecutionPlanStepKey.From(value));
        var actionKey = new ValueConverter<ActionKey, string>(value => value.Value, value => ActionKey.From(value));
        var tenantKey = new ValueConverter<TenantKey, string>(value => value.Value, value => TenantKey.From(value));
        var resourceKey = new ValueConverter<ResourceKey, string>(value => value.Value, value => ResourceKey.From(value));
        var timestamp = new ValueConverter<DateTimeOffset, long>(
            value => value.ToUnixTimeMilliseconds(),
            value => DateTimeOffset.FromUnixTimeMilliseconds(value));

        modelBuilder.Entity<MuleExecutionPlan>(entity =>
        {
            entity.HasKey(x => x.Id);
            entity.Property(x => x.Id).HasConversion(ulid).HasMaxLength(26).ValueGeneratedNever();
            entity.Property(x => x.ConcurrencyToken).HasConversion(ulid).HasMaxLength(26)
                .ValueGeneratedNever().IsConcurrencyToken();
            entity.Property(x => x.Key).HasConversion(planKey).HasMaxLength(256).IsRequired();
            entity.Property(x => x.CorrelationId).HasMaxLength(256).IsRequired();
            entity.Property(x => x.Tenant).HasConversion(tenantKey).HasMaxLength(128);
            entity.Property(x => x.Resource).HasConversion(resourceKey).HasMaxLength(256);
            entity.Property(x => x.Error).HasMaxLength(4000);
            entity.Property(x => x.CreatedOnUtc).HasConversion(timestamp);
            entity.Property(x => x.UpdatedOnUtc).HasConversion(timestamp);
            entity.Property(x => x.CompletedOnUtc).HasConversion(timestamp);
            entity.HasIndex(x => new { x.Status, x.UpdatedOnUtc });
            entity.HasIndex(x => x.CorrelationId);
            options.ConfigurePlans?.Invoke(entity);
        });

        modelBuilder.Entity<MuleExecutionPlanStep>(entity =>
        {
            entity.HasKey(x => x.Id);
            entity.Property(x => x.Id).HasConversion(ulid).HasMaxLength(26).ValueGeneratedNever();
            entity.Property(x => x.ConcurrencyToken).HasConversion(ulid).HasMaxLength(26)
                .ValueGeneratedNever().IsConcurrencyToken();
            entity.Property(x => x.PlanId).HasConversion(ulid).HasMaxLength(26).ValueGeneratedNever();
            entity.Property(x => x.Key).HasConversion(stepKey).HasMaxLength(128).IsRequired();
            entity.Property(x => x.ActionKey).HasConversion(actionKey).HasMaxLength(256).IsRequired();
            entity.Property(x => x.Dependencies).IsRequired();
            entity.Property(x => x.Payload).IsRequired();
            entity.Property(x => x.PayloadType).HasMaxLength(512).IsRequired();
            entity.Property(x => x.PayloadClrType).HasMaxLength(512).IsRequired();
            entity.Property(x => x.Lane).HasMaxLength(128);
            entity.Property(x => x.ActionId).HasConversion(ulid).HasMaxLength(26);
            entity.Property(x => x.DispatchToken).HasConversion(ulid).HasMaxLength(26);
            entity.Property(x => x.LockedUntilUtc).HasConversion(timestamp);
            entity.Property(x => x.Error).HasMaxLength(4000);
            entity.Property(x => x.CreatedOnUtc).HasConversion(timestamp);
            entity.Property(x => x.UpdatedOnUtc).HasConversion(timestamp);
            entity.Property(x => x.CompletedOnUtc).HasConversion(timestamp);
            entity.HasIndex(x => new { x.PlanId, x.Key }).IsUnique();
            entity.HasIndex(x => x.ActionId);
            entity.HasIndex(x => new { x.PlanId, x.Status, x.LockedUntilUtc });
            entity.HasOne<MuleExecutionPlan>().WithMany().HasForeignKey(x => x.PlanId).OnDelete(DeleteBehavior.Cascade);
            options.ConfigureSteps?.Invoke(entity);
        });

        return modelBuilder;
    }
}
