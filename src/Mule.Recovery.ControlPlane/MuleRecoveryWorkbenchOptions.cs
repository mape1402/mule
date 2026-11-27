namespace Mule.Recovery.ControlPlane;

public sealed class MuleRecoveryWorkbenchOptions
{
    public int MaximumPreviewSize { get; set; } = 500;

    public int MaximumBatchSize { get; set; } = 500;

    public int MaximumTrackedBatches { get; set; } = 100;
}
