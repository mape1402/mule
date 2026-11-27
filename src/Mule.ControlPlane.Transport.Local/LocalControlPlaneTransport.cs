namespace Mule.ControlPlane.Transport.Local;

using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;

internal sealed class LocalControlPlaneTransport : IControlPlaneReplicaTransport
{
    private readonly IServiceScopeFactory _scopeFactory;

    public LocalControlPlaneTransport(IServiceScopeFactory scopeFactory)
        => _scopeFactory = scopeFactory ?? throw new ArgumentNullException(nameof(scopeFactory));

    public async ValueTask<ControlPlaneEventAck> SendEventsAsync(
        ControlPlaneAgentIdentity agent,
        IReadOnlyCollection<ControlPlaneEventEnvelope> events,
        CancellationToken cancellationToken = default)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();
        return await scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>()
            .IngestAsync(agent, events, cancellationToken);
    }

    public async ValueTask SendHeartbeatAsync(ControlPlaneHeartbeat heartbeat, CancellationToken cancellationToken = default)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>()
            .RecordHeartbeatAsync(heartbeat, cancellationToken);
    }

    public async IAsyncEnumerable<ControlPlaneCommandEnvelope> ReadCommandsAsync(
        ControlPlaneAgentIdentity agent,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();
        await foreach (var command in scope.ServiceProvider.GetRequiredService<IControlPlaneCommandSource>()
            .ReadAsync(agent, cancellationToken))
            yield return command;
    }

    public async ValueTask SendCommandResultAsync(ControlPlaneCommandResult result, CancellationToken cancellationToken = default)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>()
            .RecordCommandResultAsync(result, cancellationToken);
    }
}
