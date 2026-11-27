namespace Mule.Configuration;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Mule.Enqueue;
using Mule.Execution;
using Mule.MultiTenancy;

public static class MuleMultiTenancyRegistrationExtensions
{
    public static IMuleRegistrationBuilder UseMultiTenancy(
        this IMuleRegistrationBuilder builder,
        Action<MuleMultiTenancyOptions> configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.AddServices(services =>
        {
            services.AddOptions<MuleMultiTenancyOptions>();
            if (configure != null) services.Configure(configure);
            services.TryAddSingleton<IMuleTenantContextAccessor, AsyncLocalMuleTenantContextAccessor>();
            services.TryAddSingleton<IMuleTenantAuthorizer, AllowAllMuleTenantAuthorizer>();
            services.TryAddEnumerable(ServiceDescriptor.Scoped<IMuleEnqueueFilter, MuleTenantEnqueueFilter>());
            services.TryAddEnumerable(ServiceDescriptor.Scoped<IMuleExecutionFilter, MuleTenantExecutionFilter>());
        });
    }
}
