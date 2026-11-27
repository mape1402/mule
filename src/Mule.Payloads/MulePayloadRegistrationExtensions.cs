namespace Mule.Configuration;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Mule.Payloads;

public static class MulePayloadRegistrationExtensions
{
    public static IMuleRegistrationBuilder UsePayloads(
        this IMuleRegistrationBuilder builder,
        Action<IMulePayloadsBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        return builder.AddServices(services =>
        {
            var registry = new MulePayloadRegistry();
            configure(new MulePayloadsBuilder(services, registry));
            services.Replace(ServiceDescriptor.Singleton(registry));
            services.Replace(ServiceDescriptor.Singleton<IMulePayloadPipeline, MulePayloadPipeline>());
        });
    }
}
