namespace Mule.ControlPlane.Storage.EntityFrameworkCore;

using Microsoft.EntityFrameworkCore.Metadata.Builders;

public sealed class ControlPlaneEntityFrameworkOptions
{
    public Action<EntityTypeBuilder<ControlPlaneStoredEvent>> ConfigureEvents { get; set; }
    public Action<EntityTypeBuilder<ControlPlaneActionProjection>> ConfigureActions { get; set; }
    public Action<EntityTypeBuilder<ControlPlaneAgentRecord>> ConfigureAgents { get; set; }
    public Action<EntityTypeBuilder<ControlPlaneCommandRecord>> ConfigureCommands { get; set; }
    public Action<EntityTypeBuilder<ControlPlaneActivityBucket>> ConfigureActivity { get; set; }
}
