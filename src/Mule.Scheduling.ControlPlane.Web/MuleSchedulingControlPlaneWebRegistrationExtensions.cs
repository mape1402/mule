namespace Mule.ControlPlane.Server;

using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Web;
using Mule.Scheduling.ControlPlane.Web;

public static class MuleSchedulingControlPlaneWebRegistrationExtensions
{
    public static IControlPlaneRegistrationBuilder UseMuleSchedulingWeb(this IControlPlaneRegistrationBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.AddRazorPages()
            .AddApplicationPart(typeof(MuleSchedulingControlPlaneWebRegistrationExtensions).Assembly);
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<
            IControlPlaneNavigationContributor,
            MuleSchedulingNavigationContributor>());
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<
            IConfigureOptions<RazorPagesOptions>,
            ConfigureMuleSchedulingRoutes>());
        return builder;
    }

    private sealed class ConfigureMuleSchedulingRoutes : IConfigureOptions<RazorPagesOptions>
    {
        private readonly MuleControlPlaneWebOptions _options;

        public ConfigureMuleSchedulingRoutes(IOptions<MuleControlPlaneWebOptions> options)
            => _options = options.Value;

        public void Configure(RazorPagesOptions options)
        {
            var prefix = "/" + Normalize(_options.RoutePrefix) + "/scheduling";
            options.Conventions.AddAreaPageRoute("MuleSchedulingControlPlane", "/Dashboard/Index", prefix);
            options.Conventions.AddAreaPageRoute("MuleSchedulingControlPlane", "/Schedules/Index", prefix + "/schedules");
            options.Conventions.AddAreaPageRoute("MuleSchedulingControlPlane", "/Executions/Index", prefix + "/executions");
            if (_options.RequireAuthorization)
                options.Conventions.AuthorizeAreaFolder("MuleSchedulingControlPlane", "/", _options.ViewPolicy);
        }

        private static string Normalize(string value)
            => string.IsNullOrWhiteSpace(value) ? "mule-control-plane" : value.Trim('/');
    }
}
