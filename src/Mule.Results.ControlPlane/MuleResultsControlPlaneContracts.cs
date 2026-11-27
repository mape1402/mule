namespace Mule.Results.ControlPlane;

public static class MuleResultsControlPlaneContracts
{
    public const string Capability = "mule-results-v1";
    public static readonly ContractType ActionProgress = ContractType.From("mule.actionprogress.v1");
    public static readonly ContractType ActionResult = ContractType.From("mule.actionresult.v1");
}
