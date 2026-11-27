namespace Mule.Scheduling.ControlPlane.Web;

using Mule.ControlPlane.Web;
using Zoorce.Web.UI.Abstractions.Navigation;

internal sealed class MuleSchedulingNavigationContributor : IControlPlaneNavigationContributor
{
    public IReadOnlyCollection<NavigationItem> GetItems(string routePrefix) =>
    [
        new("Scheduling", Children:
        [
            new("Overview", $"{routePrefix}/scheduling", MatchMode: NavigationMatchMode.Exact),
            new("Schedules", $"{routePrefix}/scheduling/schedules", MatchMode: NavigationMatchMode.Prefix),
            new("Executions", $"{routePrefix}/scheduling/executions", MatchMode: NavigationMatchMode.Prefix)
        ])
    ];
}
