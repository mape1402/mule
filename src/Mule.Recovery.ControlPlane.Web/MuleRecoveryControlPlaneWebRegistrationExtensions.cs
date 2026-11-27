namespace Mule.ControlPlane.Server;

using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Web;
using Mule.Recovery.ControlPlane.Web;

public static class MuleRecoveryControlPlaneWebRegistrationExtensions
{
    public static IControlPlaneRegistrationBuilder UseMuleRecoveryWorkbenchWeb(
        this IControlPlaneRegistrationBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.AddRazorPages()
            .AddApplicationPart(typeof(MuleRecoveryControlPlaneWebRegistrationExtensions).Assembly);
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<
            IControlPlaneNavigationContributor,
            MuleRecoveryNavigationContributor>());
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<
            IConfigureOptions<RazorPagesOptions>,
            ConfigureMuleRecoveryRoutes>());
        return builder;
    }

    private sealed class ConfigureMuleRecoveryRoutes : IConfigureOptions<RazorPagesOptions>
    {
        private readonly MuleControlPlaneWebOptions _options;

        public ConfigureMuleRecoveryRoutes(IOptions<MuleControlPlaneWebOptions> options)
        {
            ArgumentNullException.ThrowIfNull(options);
            _options = options.Value;
        }

        public void Configure(RazorPagesOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);
            var prefix = "/" + Normalize(_options.RoutePrefix) + "/recovery";
            options.Conventions.AddAreaPageRoute("MuleRecoveryControlPlane", "/Workbench/Index", prefix);
            if (_options.RequireAuthorization)
                options.Conventions.AuthorizeAreaFolder("MuleRecoveryControlPlane", "/", _options.ViewPolicy);
        }

        private static string Normalize(string value)
            => string.IsNullOrWhiteSpace(value) ? "mule-control-plane" : value.Trim('/');
    }
}
