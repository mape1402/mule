namespace Mule.ControlPlane.Server;

using System.Runtime.CompilerServices;
using Microsoft.Extensions.Options;

internal sealed class ControlPlaneCommandSource : IControlPlaneCommandSource
{
    private readonly IControlPlaneServerStore _store;
    private readonly ControlPlaneCommandSignal _signal;
    private readonly TimeProvider _timeProvider;
    private readonly MuleControlPlaneServerOptions _options;

    public ControlPlaneCommandSource(
        IControlPlaneServerStore store,
        ControlPlaneCommandSignal signal,
        TimeProvider timeProvider,
        IOptions<MuleControlPlaneServerOptions> options)
    {
        _store = store ?? throw new ArgumentNullException(nameof(store));
        _signal = signal ?? throw new ArgumentNullException(nameof(signal));
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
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
                Math.Max(1, _options.CommandBatchSize),
                _timeProvider.GetUtcNow(),
                cancellationToken);
            foreach (var command in commands)
                yield return command;

            if (commands.Count == 0)
                await _signal.WaitAsync(Normalize(_options.CommandPollInterval, TimeSpan.FromSeconds(5)), cancellationToken);
        }
    }

    private static TimeSpan Normalize(TimeSpan value, TimeSpan fallback) => value <= TimeSpan.Zero ? fallback : value;
}
