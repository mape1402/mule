namespace Mule.ControlPlane;

public interface IControlPlaneModule
{
    string Name { get; }

    IReadOnlyCollection<ContractType> EventTypes { get; }

    IReadOnlyCollection<ControlPlaneCommandKind> CommandKinds { get; }
}
