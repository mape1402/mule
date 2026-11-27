namespace Mule.ControlPlane.Server;

using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Web;
using Mule.Results.ControlPlane.Web;

public static class MuleResultsControlPlaneWebRegistrationExtensions
{
    public static IControlPlaneRegistrationBuilder UseMuleResultsWeb(this IControlPlaneRegistrationBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.AddRazorPages()
            .AddApplicationPart(typeof(MuleResultsControlPlaneWebRegistrationExtensions).Assembly);
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<
            IControlPlaneNavigationContributor,
            MuleResultsNavigationContributor>());
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<
            IConfigureOptions<RazorPagesOptions>,
            ConfigureMuleResultsRoutes>());
        return builder;
    }

    private sealed class ConfigureMuleResultsRoutes : IConfigureOptions<RazorPagesOptions>
    {
        private readonly MuleControlPlaneWebOptions _options;

        public ConfigureMuleResultsRoutes(IOptions<MuleControlPlaneWebOptions> options)
            => _options = options.Value;

        public void Configure(RazorPagesOptions options)
        {
            var prefix = "/" + Normalize(_options.RoutePrefix) + "/results";
            options.Conventions.AddAreaPageRoute("MuleResultsControlPlane", "/Index", prefix);
            if (_options.RequireAuthorization)
                options.Conventions.AuthorizeAreaFolder("MuleResultsControlPlane", "/", _options.ViewPolicy);
        }

        private static string Normalize(string value)
            => string.IsNullOrWhiteSpace(value) ? "mule-control-plane" : value.Trim('/');
    }
}
