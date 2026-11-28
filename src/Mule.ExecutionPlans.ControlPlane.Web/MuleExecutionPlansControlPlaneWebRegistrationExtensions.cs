namespace Mule.ControlPlane.Server;

using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Web;
using Mule.ExecutionPlans.ControlPlane.Web;

public static class MuleExecutionPlansControlPlaneWebRegistrationExtensions
{
    public static IControlPlaneRegistrationBuilder UseMuleExecutionPlansWeb(
        this IControlPlaneRegistrationBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.AddRazorPages()
            .AddApplicationPart(typeof(MuleExecutionPlansControlPlaneWebRegistrationExtensions).Assembly);
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<
            IControlPlaneNavigationContributor,
            MuleExecutionPlansNavigationContributor>());
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<
            IConfigureOptions<RazorPagesOptions>,
            ConfigureMuleExecutionPlansRoutes>());
        return builder;
    }

    private sealed class ConfigureMuleExecutionPlansRoutes : IConfigureOptions<RazorPagesOptions>
    {
        private readonly MuleControlPlaneWebOptions _options;

        public ConfigureMuleExecutionPlansRoutes(IOptions<MuleControlPlaneWebOptions> options)
            => _options = options.Value;

        public void Configure(RazorPagesOptions options)
        {
            var prefix = "/" + Normalize(_options.RoutePrefix) + "/plans";
            options.Conventions.AddAreaPageRoute("MuleExecutionPlansControlPlane", "/Index", prefix);
            if (_options.RequireAuthorization)
                options.Conventions.AuthorizeAreaFolder(
                    "MuleExecutionPlansControlPlane", "/", _options.ViewPolicy);
        }

        private static string Normalize(string value)
            => string.IsNullOrWhiteSpace(value) ? "mule-control-plane" : value.Trim('/');
    }
}
