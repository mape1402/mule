namespace Mule.ControlPlane.Web;

using Microsoft.Extensions.Options;
using Zoorce.Web.UI.Abstractions.Navigation;

internal sealed class ControlPlaneNavigationProvider : INavigationProvider
{
    private readonly string _prefix;

    public ControlPlaneNavigationProvider(IOptions<MuleControlPlaneWebOptions> options)
        => _prefix = "/" + Normalize(options.Value.RoutePrefix);

    public IReadOnlyList<NavigationItem> GetItems() =>
    [
        new("Dashboard", _prefix, MatchMode: NavigationMatchMode.Exact),
        new("Operations", Children:
        [
            new("Actions", $"{_prefix}/actions", MatchMode: NavigationMatchMode.Prefix),
            new("Agents", $"{_prefix}/agents", MatchMode: NavigationMatchMode.Prefix),
            new("Commands", $"{_prefix}/commands", MatchMode: NavigationMatchMode.Prefix)
        ])
    ];

    private static string Normalize(string value)
        => string.IsNullOrWhiteSpace(value) ? "mule-control-plane" : value.Trim('/');
}
