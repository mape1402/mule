namespace Mule.Governance.ControlPlane.Web;

using Mule.ControlPlane.Web;
using Zoorce.Web.UI.Abstractions.Navigation;

internal sealed class MuleGovernanceNavigationContributor : IControlPlaneNavigationContributor
{
    public IReadOnlyCollection<NavigationItem> GetItems(string routePrefix) =>
    [
        new("Governance", $"{routePrefix}/governance", MatchMode: NavigationMatchMode.Prefix)
    ];
}
