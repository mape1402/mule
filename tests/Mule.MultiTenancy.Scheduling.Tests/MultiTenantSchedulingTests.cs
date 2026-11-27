namespace Mule.MultiTenancy.Scheduling.Tests;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Mule.Configuration;
using Mule.Scheduling;

public sealed class MultiTenantSchedulingTests
{
    private static readonly TenantKey North = TenantKey.From("tenant:north");
    private static readonly TenantKey South = TenantKey.From("tenant:south");
    private static readonly ResourceKey Payments = ResourceKey.From("payments.api");
    private static readonly MuleTaskKey TaskKey = MuleTaskKey.From("tests.tenant.task");
    private static readonly MuleTaskName TaskName = MuleTaskName.From("tenant-task");

    [Fact]
    public async Task Filter_Should_Capture_Ambient_Context_For_Enqueue_And_Schedule()
    {
        var accessor = new TestAccessor { Current = new MuleTenantContext(North, Payments) };
        var filter = Create(accessor);
        var enqueue = new MuleTaskEnqueueOptions();
        var schedule = new MuleTaskScheduleOptions();

        await filter.ApplyAsync(new MuleTaskEnqueueFilterContext(TaskKey, TaskName, enqueue), default);
        await filter.ApplyAsync(new MuleTaskScheduleFilterContext(TaskKey, TaskName, schedule), default);

        Assert.Equal(North, enqueue.Tenant);
        Assert.Equal(Payments, enqueue.Resource);
        Assert.Equal(North, schedule.Tenant);
        Assert.Equal(Payments, schedule.Resource);
    }

    [Fact]
    public async Task Filter_Should_Respect_Explicit_Context_And_Options()
    {
        var accessor = new TestAccessor { Current = new MuleTenantContext(North, Payments) };
        var explicitResource = ResourceKey.From("orders.api");
        var enqueue = new MuleTaskEnqueueOptions { Tenant = North, Resource = explicitResource };
        var filter = Create(accessor, new MuleMultiTenancyOptions { PropagateResource = false });

        await filter.ApplyAsync(new MuleTaskEnqueueFilterContext(TaskKey, TaskName, enqueue), default);

        Assert.Equal(North, enqueue.Tenant);
        Assert.Equal(explicitResource, enqueue.Resource);

        var noResource = new MuleTaskScheduleOptions { Tenant = North };
        await filter.ApplyAsync(new MuleTaskScheduleFilterContext(TaskKey, TaskName, noResource), default);
        Assert.Null(noResource.Resource);
    }

    [Fact]
    public async Task Filter_Should_Reject_Spoofing_Unless_Override_Is_Allowed()
    {
        var accessor = new TestAccessor { Current = new MuleTenantContext(North) };
        var denied = Create(accessor);
        await Assert.ThrowsAsync<MuleTenantAccessDeniedException>(async () =>
            await denied.ApplyAsync(
                new MuleTaskEnqueueFilterContext(TaskKey, TaskName, new MuleTaskEnqueueOptions { Tenant = South }),
                default));

        var allowed = Create(accessor, new MuleMultiTenancyOptions { AllowExplicitTenantOverride = true });
        var schedule = new MuleTaskScheduleOptions { Tenant = South };
        await allowed.ApplyAsync(new MuleTaskScheduleFilterContext(TaskKey, TaskName, schedule), default);
        Assert.Equal(South, schedule.Tenant);
    }

    [Fact]
    public async Task Filter_Should_Apply_Required_Tenant_Policy()
    {
        var accessor = new TestAccessor();
        var required = Create(accessor);
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await required.ApplyAsync(
                new MuleTaskScheduleFilterContext(TaskKey, TaskName, new MuleTaskScheduleOptions()),
                default));

        var optional = Create(accessor, new MuleMultiTenancyOptions { RequireTenant = false });
        await optional.ApplyAsync(
            new MuleTaskEnqueueFilterContext(TaskKey, TaskName, new MuleTaskEnqueueOptions()),
            default);
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await optional.ApplyAsync((MuleTaskEnqueueFilterContext)null, default));
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await optional.ApplyAsync((MuleTaskScheduleFilterContext)null, default));
    }

    [Fact]
    public async Task Registration_And_Constructors_Should_Be_Valid()
    {
        var accessor = new TestAccessor();
        Assert.Throws<ArgumentNullException>(() => new MuleTenantTaskOptionsFilter(null, Options.Create(new MuleMultiTenancyOptions())));
        Assert.Throws<ArgumentNullException>(() => new MuleTenantTaskOptionsFilter(accessor, null));
        Assert.Throws<ArgumentNullException>(() => MuleMultiTenantSchedulingRegistrationExtensions.UseMultiTenantScheduling(null));

        var services = new ServiceCollection();
        services.AddMule(mule => mule
            .UseMultiTenancy(options => options.RequireTenant = false)
            .UseMultiTenantScheduling());
        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        Assert.IsType<MuleTenantTaskOptionsFilter>(Assert.Single(scope.ServiceProvider.GetServices<IMuleTaskOptionsFilter>()));
    }

    private static MuleTenantTaskOptionsFilter Create(
        IMuleTenantContextAccessor accessor,
        MuleMultiTenancyOptions options = null)
        => new(accessor, Options.Create(options ?? new MuleMultiTenancyOptions()));

    private sealed class TestAccessor : IMuleTenantContextAccessor
    {
        public MuleTenantContext Current { get; set; }

        public IDisposable BeginScope(MuleTenantContext context) => throw new NotSupportedException();
    }
}
