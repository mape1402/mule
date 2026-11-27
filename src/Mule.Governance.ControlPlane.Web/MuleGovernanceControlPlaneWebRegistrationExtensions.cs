namespace Mule.ControlPlane.Server;

using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Web;
using Mule.Governance.ControlPlane.Web;

public static class MuleGovernanceControlPlaneWebRegistrationExtensions
{
    public static IControlPlaneRegistrationBuilder UseMuleGovernanceWeb(
        this IControlPlaneRegistrationBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.AddRazorPages()
            .AddApplicationPart(typeof(MuleGovernanceControlPlaneWebRegistrationExtensions).Assembly);
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<
            IControlPlaneNavigationContributor,
            MuleGovernanceNavigationContributor>());
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<
            IConfigureOptions<RazorPagesOptions>,
            ConfigureMuleGovernanceRoutes>());
        return builder;
    }

    private sealed class ConfigureMuleGovernanceRoutes : IConfigureOptions<RazorPagesOptions>
    {
        private readonly MuleControlPlaneWebOptions _options;

        public ConfigureMuleGovernanceRoutes(IOptions<MuleControlPlaneWebOptions> options)
            => _options = options.Value;

        public void Configure(RazorPagesOptions options)
        {
            var prefix = "/" + Normalize(_options.RoutePrefix) + "/governance";
            options.Conventions.AddAreaPageRoute("MuleGovernanceControlPlane", "/Dashboard/Index", prefix);
            if (_options.RequireAuthorization)
                options.Conventions.AuthorizeAreaFolder("MuleGovernanceControlPlane", "/", _options.ViewPolicy);
        }

        private static string Normalize(string value)
            => string.IsNullOrWhiteSpace(value) ? "mule-control-plane" : value.Trim('/');
    }
}
