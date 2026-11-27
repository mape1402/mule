namespace Mule.Governance;

public sealed record MuleGovernanceSnapshot(
    IReadOnlyCollection<MuleGovernancePolicySnapshot> Policies,
    DateTimeOffset CapturedOnUtc);

public sealed record MuleGovernancePolicySnapshot(
    MuleGovernancePolicyKey Key,
    int Active,
    int ConcurrencyLimit,
    double AvailableTokens,
    int ConsecutiveFailures,
    DateTimeOffset? CircuitOpenUntilUtc,
    long Admitted,
    long Throttled,
    long RejectedByCircuit,
    bool Paused);

public interface IMuleGovernanceDiagnostics
{
    MuleGovernanceSnapshot GetSnapshot();
}

public interface IMuleGovernanceManager
{
    ValueTask SetConcurrencyLimitAsync(
        MuleGovernancePolicyKey key,
        int? limit,
        CancellationToken cancellationToken = default);

    ValueTask SetPausedAsync(
        MuleGovernancePolicyKey key,
        bool paused,
        CancellationToken cancellationToken = default);

    ValueTask ResetCircuitAsync(
        MuleGovernancePolicyKey key,
        CancellationToken cancellationToken = default);
}
