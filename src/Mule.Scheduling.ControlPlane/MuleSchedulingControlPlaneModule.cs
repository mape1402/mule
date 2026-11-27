namespace Mule.Scheduling.ControlPlane;

public sealed class MuleSchedulingControlPlaneModule : IControlPlaneModule
{
    public string Name => "Mule Scheduling";

    public IReadOnlyCollection<ContractType> EventTypes =>
    [
        MuleSchedulingControlPlaneContracts.ScheduleChanged,
        MuleSchedulingControlPlaneContracts.ScheduleDeleted,
        MuleSchedulingControlPlaneContracts.OccurrenceChanged
    ];

    public IReadOnlyCollection<ControlPlaneCommandKind> CommandKinds => [ControlPlaneCommandKind.Extension];
}
