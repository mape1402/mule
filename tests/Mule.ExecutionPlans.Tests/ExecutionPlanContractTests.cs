namespace Mule.ExecutionPlans.Tests;

using Mule.ExecutionPlans;

public sealed class ExecutionPlanContractTests
{
    [Fact]
    public void Dependency_Codec_Should_Handle_Empty_Null_And_Typed_Values()
    {
        Assert.Empty(ExecutionPlanDependencies.Deserialize(null));
        Assert.Empty(ExecutionPlanDependencies.Deserialize(" "));
        Assert.Empty(ExecutionPlanDependencies.Deserialize("null"));
        var keys = ExecutionPlanDependencies.Deserialize("[\"first\",\"second\"]");
        Assert.Equal(["first", "second"], keys.Select(x => x.Value));
        Assert.Equal("[\"first\",\"second\"]", ExecutionPlanDependencies.Serialize(keys));
    }

    [Fact]
    public void Lifecycle_Contracts_Should_Expose_All_Values()
    {
        var now = DateTimeOffset.UtcNow;
        var planId = Ulid.NewUlid();
        var stepId = Ulid.NewUlid();
        var actionId = Ulid.NewUlid();
        var plan = new MuleExecutionPlanChangedEvent(
            planId, "orders.v1", MuleExecutionPlanStatus.Failed, "correlation",
            "tenant", "resource", "boom", now);
        Assert.Equal(planId, plan.PlanId);
        Assert.Equal("orders.v1", plan.PlanKey);
        Assert.Equal(MuleExecutionPlanStatus.Failed, plan.Status);
        Assert.Equal("correlation", plan.CorrelationId);
        Assert.Equal("tenant", plan.Tenant);
        Assert.Equal("resource", plan.Resource);
        Assert.Equal("boom", plan.Error);
        Assert.Equal(now, plan.UpdatedOnUtc);

        var step = new MuleExecutionPlanStepChangedEvent(
            planId, stepId, "reserve", "orders.reserve.v1", actionId,
            MuleExecutionPlanStepStatus.Completed, null, now);
        Assert.Equal(planId, step.PlanId);
        Assert.Equal(stepId, step.StepId);
        Assert.Equal("reserve", step.StepKey);
        Assert.Equal("orders.reserve.v1", step.ActionKey);
        Assert.Equal(actionId, step.ActionId);
        Assert.Equal(MuleExecutionPlanStepStatus.Completed, step.Status);
        Assert.Null(step.Error);
        Assert.Equal(now, step.UpdatedOnUtc);
        Assert.Empty(step.DependsOn);
        Assert.Null(step.Lane);

        var dependent = new MuleExecutionPlanStepChangedEvent(
            planId, stepId, "capture", "orders.capture.v1", null,
            MuleExecutionPlanStepStatus.Pending, null, now, ["reserve"], "orders");
        Assert.Equal(["reserve"], dependent.DependsOn);
        Assert.Equal("orders", dependent.Lane);
    }
}
