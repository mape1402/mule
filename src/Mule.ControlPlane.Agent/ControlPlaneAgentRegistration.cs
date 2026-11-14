namespace Mule.ControlPlane.Agent;

using Microsoft.Extensions.DependencyInjection;

public interface IControlPlaneAgentBuilder
{
    IServiceCollection Services { get; }
}

internal sealed class ControlPlaneAgentBuilder : IControlPlaneAgentBuilder
{
    public ControlPlaneAgentBuilder(IServiceCollection services) => Services = services;
    public IServiceCollection Services { get; }
}
