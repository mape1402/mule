namespace Mule.ControlPlane.Server;

using Microsoft.Extensions.DependencyInjection;

public interface IControlPlaneRegistrationBuilder
{
    IServiceCollection Services { get; }

    IControlPlaneRegistrationBuilder Configure(Action<MuleControlPlaneServerOptions> configure);
}

internal sealed class ControlPlaneRegistrationBuilder : IControlPlaneRegistrationBuilder
{
    public ControlPlaneRegistrationBuilder(IServiceCollection services)
        => Services = services ?? throw new ArgumentNullException(nameof(services));

    public IServiceCollection Services { get; }

    public IControlPlaneRegistrationBuilder Configure(Action<MuleControlPlaneServerOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        Services.Configure(configure);
        return this;
    }
}
