namespace Mule.ControlPlane.Server;

internal sealed class ControlPlaneCommandService : IControlPlaneCommandService
{
    private readonly IControlPlaneServerStore _store;
    private readonly ControlPlaneCommandSignal _signal;

    public ControlPlaneCommandService(IControlPlaneServerStore store, ControlPlaneCommandSignal signal)
    {
        _store = store ?? throw new ArgumentNullException(nameof(store));
        _signal = signal ?? throw new ArgumentNullException(nameof(signal));
    }

    public async ValueTask<ControlPlaneCommandEnvelope> ScheduleAsync(
        ControlPlaneCommandEnvelope command,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(command);
        if (command.CommandId == Ulid.Empty)
            throw new ArgumentException("A command ID is required.", nameof(command));
        if (command.ContractVersion != ControlPlaneCommandEnvelope.CurrentContractVersion)
            throw new ArgumentException("The command contract version is not supported.", nameof(command));

        var persisted = await _store.AddCommandAsync(command, cancellationToken);
        _signal.Pulse();
        return persisted;
    }

    public ValueTask<ControlPlaneCommandResult> GetResultAsync(
        Ulid commandId,
        CancellationToken cancellationToken = default)
    {
        if (commandId == Ulid.Empty)
            throw new ArgumentException("A command ID is required.", nameof(commandId));

        return _store.GetCommandResultAsync(commandId, cancellationToken);
    }
}
