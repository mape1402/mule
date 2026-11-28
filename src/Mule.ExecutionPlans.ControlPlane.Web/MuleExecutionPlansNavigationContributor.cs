namespace Mule.ExecutionPlans.ControlPlane.Web;

using Mule.ControlPlane.Web;
using Zoorce.Web.UI.Abstractions.Navigation;

internal sealed class MuleExecutionPlansNavigationContributor : IControlPlaneNavigationContributor
{
    public IReadOnlyCollection<NavigationItem> GetItems(string routePrefix) =>
    [
        new("Execution plans", $"{routePrefix}/plans", MatchMode: NavigationMatchMode.Prefix)
    ];
}
