namespace Mule.Governance.ControlPlane;

public static class MuleGovernanceControlPlaneContracts
{
    public const string Capability = "mule.governance.v1";

    public static readonly ContractType Snapshot = ContractType.From("mule.governance.snapshot.v1");
    public static readonly ContractType Throttled = ContractType.From("mule.governance.throttled.v1");
    public static readonly ContractType CircuitOpened = ContractType.From("mule.governance.circuit-opened.v1");
    public static readonly ContractType SetLimit = ContractType.From("mule.governance.set-limit.v1");
    public static readonly ContractType SetPaused = ContractType.From("mule.governance.set-paused.v1");
    public static readonly ContractType ResetCircuit = ContractType.From("mule.governance.reset-circuit.v1");
}

public sealed record MuleGovernanceSnapshotPayload(
    IReadOnlyCollection<MuleGovernancePolicyPayload> Policies,
    DateTimeOffset CapturedOnUtc);

public sealed record MuleGovernancePolicyPayload(
    string Key,
    int Active,
    int ConcurrencyLimit,
    double AvailableTokens,
    int ConsecutiveFailures,
    DateTimeOffset? CircuitOpenUntilUtc,
    long Admitted,
    long Throttled,
    long RejectedByCircuit,
    bool Paused);

public sealed record MuleGovernanceEventPayload(
    string ActionId,
    string ActionKey,
    string Lane,
    string Tenant,
    string Resource,
    string PolicyKey,
    string Reason,
    DateTimeOffset EffectiveUntilUtc);

public sealed record MuleGovernanceSetLimitCommand(string PolicyKey, int? Limit);

public sealed record MuleGovernanceSetPausedCommand(string PolicyKey, bool Paused);

public sealed record MuleGovernanceResetCircuitCommand(string PolicyKey);
