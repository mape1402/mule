namespace Mule.ControlPlane.Server;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Web;
using Zoorce.Web.UI;
using Zoorce.Web.UI.Abstractions.Navigation;
using Zoorce.Web.UI.Theming;

public static class ControlPlaneWebRegistrationExtensions
{
    public static IControlPlaneRegistrationBuilder UseWeb(
        this IControlPlaneRegistrationBuilder builder,
        Action<MuleControlPlaneWebOptions> configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var options = new MuleControlPlaneWebOptions();
        configure?.Invoke(options);
        builder.Services.Configure<MuleControlPlaneWebOptions>(registered => Copy(options, registered));
        builder.Services.AddRazorPages()
            .AddApplicationPart(typeof(ControlPlaneWebRegistrationExtensions).Assembly)
            .AddZoorceWebUI(shell =>
            {
                shell.ApplicationName = options.ApplicationName;
                shell.BrandMark = "M";
                shell.UseThemePreset(ZoorceThemePreset.Amethyst);
            });
        builder.Services.AddAuthorization();
        builder.Services.AddSignalR();
        builder.Services.Replace(ServiceDescriptor.Scoped<INavigationProvider, ControlPlaneNavigationProvider>());
        builder.Services.TryAddSingleton<ControlPlaneChangeQueue>();
        builder.Services.Replace(ServiceDescriptor.Singleton<IControlPlaneChangePublisher>(provider => provider.GetRequiredService<ControlPlaneChangeQueue>()));
        builder.Services.AddHostedService<SignalRControlPlaneChangeDispatcher>();
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IConfigureOptions<RazorPagesOptions>, ConfigureControlPlaneRoutes>());
        return builder;
    }

    public static IEndpointRouteBuilder MapMuleControlPlaneWeb(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        var options = endpoints.ServiceProvider.GetRequiredService<IOptions<MuleControlPlaneWebOptions>>().Value;
        endpoints.MapHub<ControlPlaneChangeHub>($"/{Normalize(options.RoutePrefix)}/live");
        endpoints.MapRazorPages();
        return endpoints;
    }

    private static void Copy(MuleControlPlaneWebOptions source, MuleControlPlaneWebOptions target)
    {
        target.RoutePrefix = source.RoutePrefix;
        target.ApplicationName = source.ApplicationName;
        target.RequireAuthorization = source.RequireAuthorization;
        target.ViewPolicy = source.ViewPolicy;
        target.ExecutePolicy = source.ExecutePolicy;
    }

    private static string Normalize(string value)
        => string.IsNullOrWhiteSpace(value) ? "mule-control-plane" : value.Trim('/');

    private sealed class ConfigureControlPlaneRoutes : IConfigureOptions<RazorPagesOptions>
    {
        private readonly MuleControlPlaneWebOptions _options;

        public ConfigureControlPlaneRoutes(IOptions<MuleControlPlaneWebOptions> options) => _options = options.Value;

        public void Configure(RazorPagesOptions options)
        {
            var prefix = "/" + Normalize(_options.RoutePrefix);
            options.Conventions.AddAreaPageRoute("MuleControlPlane", "/Dashboard/Index", prefix);
            options.Conventions.AddAreaPageRoute("MuleControlPlane", "/Actions/Index", prefix + "/actions");
            options.Conventions.AddAreaPageRoute("MuleControlPlane", "/Agents/Index", prefix + "/agents");
            options.Conventions.AddAreaPageRoute("MuleControlPlane", "/Commands/Index", prefix + "/commands");
            if (_options.RequireAuthorization)
                options.Conventions.AuthorizeAreaFolder("MuleControlPlane", "/", _options.ViewPolicy);
        }
    }
}
