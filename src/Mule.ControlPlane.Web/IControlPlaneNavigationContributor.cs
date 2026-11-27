namespace Mule.ControlPlane.Web;

using Zoorce.Web.UI.Abstractions.Navigation;

public interface IControlPlaneNavigationContributor
{
    IReadOnlyCollection<NavigationItem> GetItems(string routePrefix);
}
