namespace Mule.ControlPlane.Transport.Grpc;

using global::Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using Mule.ControlPlane.Transport.Grpc.Protocol;

internal sealed class ControlPlaneGrpcService : ControlPlaneStream.ControlPlaneStreamBase
{
    private readonly IServiceScopeFactory _scopeFactory;

    public ControlPlaneGrpcService(IServiceScopeFactory scopeFactory)
        => _scopeFactory = scopeFactory ?? throw new ArgumentNullException(nameof(scopeFactory));

    public override async Task Connect(
        IAsyncStreamReader<AgentMessage> requestStream,
        IServerStreamWriter<ServerMessage> responseStream,
        ServerCallContext context)
    {
        if (!await requestStream.MoveNext(context.CancellationToken) || requestStream.Current.Hello?.Agent == null)
            throw new RpcException(new Status(StatusCode.InvalidArgument, "The first message must identify the agent."));
        var identity = GrpcControlPlaneMapper.ToModel(requestStream.Current.Hello.Agent);
        var writeGate = new SemaphoreSlim(1, 1);
        await WriteAsync(responseStream, writeGate, new ServerMessage { HelloAck = true }, context.CancellationToken);
        using var connection = CancellationTokenSource.CreateLinkedTokenSource(context.CancellationToken);
        var receive = ReceiveAsync(identity, requestStream, responseStream, writeGate, connection.Token);
        var dispatch = DispatchCommandsAsync(identity, responseStream, writeGate, connection.Token);
        var completed = await Task.WhenAny(receive, dispatch);
        connection.Cancel();
        await completed;
        try { await Task.WhenAll(receive, dispatch); }
        catch (OperationCanceledException) when (connection.IsCancellationRequested) { }
    }

    private async Task ReceiveAsync(
        ControlPlaneAgentIdentity identity,
        IAsyncStreamReader<AgentMessage> requests,
        IServerStreamWriter<ServerMessage> responses,
        SemaphoreSlim writeGate,
        CancellationToken cancellationToken)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();
        var ingestion = scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>();
        while (await requests.MoveNext(cancellationToken))
        {
            var message = requests.Current;
            if (message.Events != null)
            {
                var acknowledgement = await ingestion.IngestAsync(
                    identity,
                    message.Events.Events.Select(GrpcControlPlaneMapper.ToModel).ToArray(),
                    cancellationToken);
                var result = new EventAckMessage
                {
                    BatchId = message.Events.BatchId,
                    ContiguousSequence = acknowledgement.ContiguousSequence
                };
                result.AcceptedEventIds.AddRange(acknowledgement.AcceptedEventIds.Select(x => x.ToString()));
                result.RejectedEventIds.AddRange(acknowledgement.RejectedEventIds.Select(x => x.ToString()));
                await WriteAsync(responses, writeGate, new ServerMessage { EventAck = result }, cancellationToken);
            }
            else if (message.Heartbeat != null)
            {
                await ingestion.RecordHeartbeatAsync(GrpcControlPlaneMapper.ToModel(message.Heartbeat), cancellationToken);
            }
            else if (message.CommandResult != null)
            {
                await ingestion.RecordCommandResultAsync(GrpcControlPlaneMapper.ToModel(message.CommandResult), cancellationToken);
            }
        }
    }

    private async Task DispatchCommandsAsync(
        ControlPlaneAgentIdentity identity,
        IServerStreamWriter<ServerMessage> responses,
        SemaphoreSlim writeGate,
        CancellationToken cancellationToken)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();
        var commands = scope.ServiceProvider.GetRequiredService<IControlPlaneCommandSource>();
        await foreach (var command in commands.ReadAsync(identity, cancellationToken))
            await WriteAsync(responses, writeGate, new ServerMessage { Command = GrpcControlPlaneMapper.ToMessage(command) }, cancellationToken);
    }

    private static async ValueTask WriteAsync(
        IServerStreamWriter<ServerMessage> stream,
        SemaphoreSlim gate,
        ServerMessage message,
        CancellationToken cancellationToken)
    {
        await gate.WaitAsync(cancellationToken);
        try { await stream.WriteAsync(message, cancellationToken); }
        finally { gate.Release(); }
    }
}
