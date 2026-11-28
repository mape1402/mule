namespace Mule.ExecutionPlans.EntityFrameworkCore;

using Microsoft.EntityFrameworkCore.Metadata.Builders;

public sealed class MuleExecutionPlansEntityFrameworkOptions
{
    public Action<EntityTypeBuilder<MuleExecutionPlan>> ConfigurePlans { get; set; }

    public Action<EntityTypeBuilder<MuleExecutionPlanStep>> ConfigureSteps { get; set; }
}
