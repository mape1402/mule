namespace Mule.ControlPlane;

/// <summary>
/// Marks an additional Control Plane transport that receives the same agent stream as the primary transport.
/// </summary>
public interface IControlPlaneReplicaTransport : IControlPlaneTransport;
