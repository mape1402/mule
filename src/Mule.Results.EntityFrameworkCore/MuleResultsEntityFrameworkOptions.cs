namespace Mule.Results.EntityFrameworkCore;

using Microsoft.EntityFrameworkCore.Metadata.Builders;

public sealed class MuleResultsEntityFrameworkOptions
{
    public Action<EntityTypeBuilder<MuleActionResult>> ConfigureResults { get; set; }

    public Action<EntityTypeBuilder<MuleActionProgress>> ConfigureProgress { get; set; }
}
