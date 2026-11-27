namespace Mule.Configuration;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Mule.MultiTenancy.Scheduling;
using Mule.Scheduling;

public static class MuleMultiTenantSchedulingRegistrationExtensions
{
    public static IMuleRegistrationBuilder UseMultiTenantScheduling(this IMuleRegistrationBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.AddServices(services =>
            services.TryAddEnumerable(
                ServiceDescriptor.Scoped<IMuleTaskOptionsFilter, MuleTenantTaskOptionsFilter>()));
    }
}
