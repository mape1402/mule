namespace Microsoft.EntityFrameworkCore;

using Microsoft.EntityFrameworkCore.Storage.ValueConversion;
using Mule;
using Mule.Results;
using Mule.Results.EntityFrameworkCore;

public static class MuleResultsModelBuilderExtensions
{
    public static ModelBuilder UseMuleResultsModel(
        this ModelBuilder modelBuilder,
        Action<MuleResultsEntityFrameworkOptions> configure = null)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);
        var options = new MuleResultsEntityFrameworkOptions();
        configure?.Invoke(options);
        var ulid = new ValueConverter<Ulid, string>(value => value.ToString(), value => Ulid.Parse(value));
        var timestamp = new ValueConverter<DateTimeOffset, long>(
            value => value.ToUnixTimeMilliseconds(),
            value => DateTimeOffset.FromUnixTimeMilliseconds(value));

        modelBuilder.Entity<MuleActionResult>(entity =>
        {
            entity.HasKey(x => x.ActionId);
            entity.Property(x => x.ActionId).HasConversion(ulid).HasMaxLength(26).ValueGeneratedNever();
            entity.Property(x => x.ResultType).HasMaxLength(512).IsRequired();
            entity.Property(x => x.Payload).IsRequired();
            entity.Property(x => x.CreatedOnUtc).HasConversion(timestamp);
            entity.Property(x => x.UpdatedOnUtc).HasConversion(timestamp);
            entity.HasIndex(x => x.UpdatedOnUtc);
            options.ConfigureResults?.Invoke(entity);
        });

        modelBuilder.Entity<MuleActionProgress>(entity =>
        {
            entity.HasKey(x => x.Id);
            entity.Property(x => x.Id).HasConversion(ulid).HasMaxLength(26).ValueGeneratedNever();
            entity.Property(x => x.ActionId).HasConversion(ulid).HasMaxLength(26).ValueGeneratedNever();
            entity.Property(x => x.Message).HasMaxLength(1024);
            entity.Property(x => x.ProgressType).HasMaxLength(512).IsRequired();
            entity.Property(x => x.Payload).IsRequired();
            entity.Property(x => x.OccurredOnUtc).HasConversion(timestamp);
            entity.HasIndex(x => new { x.ActionId, x.Sequence }).IsUnique();
            entity.HasIndex(x => x.OccurredOnUtc);
            options.ConfigureProgress?.Invoke(entity);
        });

        return modelBuilder;
    }
}
