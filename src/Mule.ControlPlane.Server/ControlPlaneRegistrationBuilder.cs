namespace Mule.ControlPlane.Server;

using Microsoft.Extensions.DependencyInjection;

public interface IControlPlaneRegistrationBuilder
{
    IServiceCollection Services { get; }
}

internal sealed class ControlPlaneRegistrationBuilder : IControlPlaneRegistrationBuilder
{
    public ControlPlaneRegistrationBuilder(IServiceCollection services)
        => Services = services ?? throw new ArgumentNullException(nameof(services));

    public IServiceCollection Services { get; }
}
