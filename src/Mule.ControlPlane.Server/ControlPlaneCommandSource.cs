namespace Mule.ControlPlane.Server;

using System.Runtime.CompilerServices;

internal sealed class ControlPlaneCommandSource : IControlPlaneCommandSource
{
    private readonly IControlPlaneServerStore _store;
    private readonly ControlPlaneCommandSignal _signal;
    private readonly TimeProvider _timeProvider;

    public ControlPlaneCommandSource(
        IControlPlaneServerStore store,
        ControlPlaneCommandSignal signal,
        TimeProvider timeProvider)
    {
        _store = store ?? throw new ArgumentNullException(nameof(store));
        _signal = signal ?? throw new ArgumentNullException(nameof(signal));
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
    }

    public async IAsyncEnumerable<ControlPlaneCommandEnvelope> ReadAsync(
        ControlPlaneAgentIdentity agent,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(agent);
        while (!cancellationToken.IsCancellationRequested)
        {
            var commands = await _store.ClaimCommandsAsync(
                agent,
                32,
                _timeProvider.GetUtcNow(),
                cancellationToken);
            foreach (var command in commands)
                yield return command;

            if (commands.Count == 0)
                await _signal.WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);
        }
    }
}
