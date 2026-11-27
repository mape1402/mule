namespace Mule.Governance;

public interface IMuleGovernanceObserver
{
    ValueTask OnThrottledAsync(
        DurableAction action,
        MuleGovernancePolicyKey policyKey,
        string reason,
        DateTimeOffset retryOnUtc,
        CancellationToken cancellationToken = default);

    ValueTask OnCircuitOpenedAsync(
        DurableAction action,
        MuleGovernancePolicyKey policyKey,
        DateTimeOffset openUntilUtc,
        CancellationToken cancellationToken = default);
}
