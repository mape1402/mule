namespace Mule.Results.ControlPlane.Web;

using Mule.ControlPlane.Web;
using Zoorce.Web.UI.Abstractions.Navigation;

internal sealed class MuleResultsNavigationContributor : IControlPlaneNavigationContributor
{
    public IReadOnlyCollection<NavigationItem> GetItems(string routePrefix) =>
    [
        new("Progress & outputs", $"{routePrefix}/results", MatchMode: NavigationMatchMode.Prefix)
    ];
}
