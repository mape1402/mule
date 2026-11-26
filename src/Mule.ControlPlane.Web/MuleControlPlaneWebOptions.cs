namespace Mule.ControlPlane.Web;

public sealed class MuleControlPlaneWebOptions
{
    public string RoutePrefix { get; set; } = "mule-control-plane";
    public string ApplicationName { get; set; } = "Mule Control Plane";
    public bool RequireAuthorization { get; set; } = true;
    public string ViewPolicy { get; set; } = "MuleControlPlane.View";
    public string ExecutePolicy { get; set; } = "MuleControlPlane.Execute";
}
