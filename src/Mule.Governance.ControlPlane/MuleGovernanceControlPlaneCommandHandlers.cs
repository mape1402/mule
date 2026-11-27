namespace Mule.Governance.ControlPlane;

using System.Text.Json;

internal abstract class MuleGovernanceCommandHandler<TRequest> : IControlPlaneCommandHandler
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    protected readonly IMuleGovernanceManager Governance;

    protected MuleGovernanceCommandHandler(IMuleGovernanceManager governance)
        => Governance = governance ?? throw new ArgumentNullException(nameof(governance));

    public ControlPlaneCommandKind Kind => ControlPlaneCommandKind.Extension;
    public abstract ContractType CommandType { get; }

    public async ValueTask<ControlPlaneCommandExecutionResult> ExecuteAsync(
        ControlPlaneCommandEnvelope command,
        CancellationToken cancellationToken = default)
    {
        TRequest request;
        try
        {
            request = JsonSerializer.Deserialize<TRequest>(command.Payload, Json);
        }
        catch (JsonException)
        {
            return Invalid();
        }
        if (request == null)
            return Invalid();
        try
        {
            return await ExecuteAsync(request, cancellationToken);
        }
        catch (ArgumentException exception)
        {
            return ControlPlaneCommandExecutionResult.Rejected("invalid_policy", exception.Message);
        }
        catch (KeyNotFoundException exception)
        {
            return ControlPlaneCommandExecutionResult.Rejected("policy_not_found", exception.Message);
        }
    }

    protected abstract ValueTask<ControlPlaneCommandExecutionResult> ExecuteAsync(
        TRequest request,
        CancellationToken cancellationToken);

    private static ControlPlaneCommandExecutionResult Invalid()
        => ControlPlaneCommandExecutionResult.Rejected("invalid_command", "The governance command payload is invalid.");
}

internal sealed class SetMuleGovernanceLimitCommandHandler(IMuleGovernanceManager governance)
    : MuleGovernanceCommandHandler<MuleGovernanceSetLimitCommand>(governance)
{
    public override ContractType CommandType => MuleGovernanceControlPlaneContracts.SetLimit;

    protected override async ValueTask<ControlPlaneCommandExecutionResult> ExecuteAsync(
        MuleGovernanceSetLimitCommand request,
        CancellationToken cancellationToken)
    {
        await Governance.SetConcurrencyLimitAsync(
            MuleGovernancePolicyKey.Parse(request.PolicyKey),
            request.Limit,
            cancellationToken);
        return ControlPlaneCommandExecutionResult.Completed("Governance concurrency limit updated.");
    }
}

internal sealed class SetMuleGovernancePausedCommandHandler(IMuleGovernanceManager governance)
    : MuleGovernanceCommandHandler<MuleGovernanceSetPausedCommand>(governance)
{
    public override ContractType CommandType => MuleGovernanceControlPlaneContracts.SetPaused;

    protected override async ValueTask<ControlPlaneCommandExecutionResult> ExecuteAsync(
        MuleGovernanceSetPausedCommand request,
        CancellationToken cancellationToken)
    {
        await Governance.SetPausedAsync(
            MuleGovernancePolicyKey.Parse(request.PolicyKey),
            request.Paused,
            cancellationToken);
        return ControlPlaneCommandExecutionResult.Completed(request.Paused
            ? "Governance policy paused."
            : "Governance policy resumed.");
    }
}

internal sealed class ResetMuleGovernanceCircuitCommandHandler(IMuleGovernanceManager governance)
    : MuleGovernanceCommandHandler<MuleGovernanceResetCircuitCommand>(governance)
{
    public override ContractType CommandType => MuleGovernanceControlPlaneContracts.ResetCircuit;

    protected override async ValueTask<ControlPlaneCommandExecutionResult> ExecuteAsync(
        MuleGovernanceResetCircuitCommand request,
        CancellationToken cancellationToken)
    {
        await Governance.ResetCircuitAsync(
            MuleGovernancePolicyKey.Parse(request.PolicyKey),
            cancellationToken);
        return ControlPlaneCommandExecutionResult.Completed("Governance circuit reset.");
    }
}
