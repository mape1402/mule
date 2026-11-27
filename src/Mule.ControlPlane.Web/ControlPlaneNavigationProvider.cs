namespace Mule.ControlPlane.Web;

using Microsoft.Extensions.Options;
using Zoorce.Web.UI.Abstractions.Navigation;

internal sealed class ControlPlaneNavigationProvider : INavigationProvider
{
    private readonly string _prefix;
    private readonly IReadOnlyCollection<IControlPlaneNavigationContributor> _contributors;

    public ControlPlaneNavigationProvider(
        IOptions<MuleControlPlaneWebOptions> options,
        IEnumerable<IControlPlaneNavigationContributor> contributors = null)
    {
        _prefix = "/" + Normalize(options.Value.RoutePrefix);
        _contributors = contributors?.ToArray() ?? Array.Empty<IControlPlaneNavigationContributor>();
    }

    public IReadOnlyList<NavigationItem> GetItems()
    {
        List<NavigationItem> items =
        [
            new("Dashboard", _prefix, MatchMode: NavigationMatchMode.Exact),
            new("Operations", Children:
            [
                new("Actions", $"{_prefix}/actions", MatchMode: NavigationMatchMode.Prefix),
                new("Agents", $"{_prefix}/agents", MatchMode: NavigationMatchMode.Prefix),
                new("Commands", $"{_prefix}/commands", MatchMode: NavigationMatchMode.Prefix)
            ])
        ];
        foreach (var contributor in _contributors)
            items.AddRange(contributor.GetItems(_prefix));
        return items;
    }

    private static string Normalize(string value)
        => string.IsNullOrWhiteSpace(value) ? "mule-control-plane" : value.Trim('/');
}
