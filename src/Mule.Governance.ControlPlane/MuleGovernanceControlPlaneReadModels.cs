namespace Mule.Governance.ControlPlane;

public sealed record MuleGovernanceAgentSnapshot(
    ServiceId ServiceId,
    EnvironmentId Environment,
    InstanceId InstanceId,
    IReadOnlyCollection<MuleGovernancePolicyPayload> Policies,
    DateTimeOffset CapturedOnUtc);

public sealed record MuleGovernanceEventSummary(
    ServiceId ServiceId,
    EnvironmentId Environment,
    InstanceId InstanceId,
    ContractType Type,
    MuleGovernanceEventPayload Event,
    DateTimeOffset OccurredOnUtc);

public sealed record MuleGovernanceDashboardSnapshot(
    int Policies,
    int Active,
    int Paused,
    int OpenCircuits,
    long Admitted,
    long Throttled,
    long RejectedByCircuit,
    IReadOnlyCollection<MuleGovernanceAgentSnapshot> Agents,
    IReadOnlyCollection<MuleGovernanceEventSummary> RecentEvents);

public interface IMuleGovernanceControlPlaneQueryService
{
    ValueTask<MuleGovernanceDashboardSnapshot> GetDashboardAsync(
        ServiceId? serviceId = null,
        EnvironmentId? environment = null,
        CancellationToken cancellationToken = default);
}
