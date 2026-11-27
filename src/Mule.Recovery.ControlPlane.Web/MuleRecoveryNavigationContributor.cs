namespace Mule.Recovery.ControlPlane.Web;

using Mule.ControlPlane.Web;
using Zoorce.Web.UI.Abstractions.Navigation;

internal sealed class MuleRecoveryNavigationContributor : IControlPlaneNavigationContributor
{
    public IReadOnlyCollection<NavigationItem> GetItems(string routePrefix) =>
    [
        new("Recovery", $"{routePrefix}/recovery", MatchMode: NavigationMatchMode.Prefix)
    ];
}
