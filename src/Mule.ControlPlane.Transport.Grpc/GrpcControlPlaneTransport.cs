namespace Mule.ControlPlane.Transport.Grpc;

using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using global::Grpc.Core;
using global::Grpc.Net.Client;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Transport.Grpc.Protocol;

internal sealed class GrpcControlPlaneTransport : IControlPlaneTransport, IAsyncDisposable
{
    private readonly GrpcControlPlaneOptions _options;
    private readonly IControlPlaneCredentialProvider _credentials;
    private readonly SemaphoreSlim _connectionGate = new(1, 1);
    private readonly SemaphoreSlim _writeGate = new(1, 1);
    private readonly ConcurrentDictionary<string, TaskCompletionSource<ControlPlaneEventAck>> _acknowledgements = new();
    private readonly Channel<ControlPlaneCommandEnvelope> _commands = Channel.CreateUnbounded<ControlPlaneCommandEnvelope>();
    private GrpcChannel _channel;
    private AsyncDuplexStreamingCall<AgentMessage, ServerMessage> _call;
    private Task _reader;
    private ControlPlaneAgentIdentity _identity;

    public GrpcControlPlaneTransport(IOptions<GrpcControlPlaneOptions> options, IControlPlaneCredentialProvider credentials = null)
    {
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
        _credentials = credentials;
    }

    public async ValueTask<ControlPlaneEventAck> SendEventsAsync(
        ControlPlaneAgentIdentity agent,
        IReadOnlyCollection<ControlPlaneEventEnvelope> events,
        CancellationToken cancellationToken = default)
    {
        await EnsureConnectedAsync(agent, cancellationToken);
        var batchId = Ulid.NewUlid().ToString();
        var completion = new TaskCompletionSource<ControlPlaneEventAck>(TaskCreationOptions.RunContinuationsAsynchronously);
        _acknowledgements[batchId] = completion;
        var batch = new EventBatchMessage { BatchId = batchId };
        batch.Events.AddRange(events.Select(GrpcControlPlaneMapper.ToMessage));
        try
        {
            await WriteAsync(new AgentMessage { Events = batch }, cancellationToken);
            return await completion.Task.WaitAsync(cancellationToken);
        }
        finally
        {
            _acknowledgements.TryRemove(batchId, out _);
        }
    }

    public async ValueTask SendHeartbeatAsync(ControlPlaneHeartbeat heartbeat, CancellationToken cancellationToken = default)
    {
        await EnsureConnectedAsync(heartbeat.Agent, cancellationToken);
        await WriteAsync(new AgentMessage { Heartbeat = GrpcControlPlaneMapper.ToMessage(heartbeat) }, cancellationToken);
    }

    public async IAsyncEnumerable<ControlPlaneCommandEnvelope> ReadCommandsAsync(
        ControlPlaneAgentIdentity agent,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        await EnsureConnectedAsync(agent, cancellationToken);
        await foreach (var command in _commands.Reader.ReadAllAsync(cancellationToken))
            yield return command;
    }

    public async ValueTask SendCommandResultAsync(ControlPlaneCommandResult result, CancellationToken cancellationToken = default)
    {
        await EnsureConnectedAsync(result.Agent, cancellationToken);
        await WriteAsync(new AgentMessage { CommandResult = GrpcControlPlaneMapper.ToMessage(result) }, cancellationToken);
    }

    private async ValueTask EnsureConnectedAsync(ControlPlaneAgentIdentity agent, CancellationToken cancellationToken)
    {
        if (_call != null && _reader is { IsCompleted: false }) return;
        await _connectionGate.WaitAsync(cancellationToken);
        try
        {
            if (_call != null && _reader is { IsCompleted: false }) return;
            if (_options.Address == null) throw new InvalidOperationException("A Control Plane gRPC address is required.");
            await DisposeConnectionAsync();
            var channelOptions = _options.ChannelOptions ?? new GrpcChannelOptions();
            _channel = _options.ChannelFactory?.Invoke(_options.Address, channelOptions)
                ?? GrpcChannel.ForAddress(_options.Address, channelOptions);
            var headers = new Metadata();
            if (_credentials != null)
            {
                foreach (var pair in await _credentials.GetHeadersAsync(cancellationToken))
                    headers.Add(pair.Key, pair.Value);
            }
            _call = new ControlPlaneStream.ControlPlaneStreamClient(_channel).Connect(headers, cancellationToken: cancellationToken);
            _identity = agent;
            _reader = ReadServerAsync(_call.ResponseStream, cancellationToken);
            await WriteAsync(new AgentMessage { Hello = new HelloMessage { Agent = GrpcControlPlaneMapper.ToMessage(agent) } }, cancellationToken);
        }
        finally
        {
            _connectionGate.Release();
        }
    }

    private async Task ReadServerAsync(IAsyncStreamReader<ServerMessage> reader, CancellationToken cancellationToken)
    {
        try
        {
            while (await reader.MoveNext(cancellationToken))
            {
                var message = reader.Current;
                if (message.EventAck != null && _acknowledgements.TryGetValue(message.EventAck.BatchId, out var completion))
                {
                    completion.TrySetResult(new ControlPlaneEventAck
                    {
                        ContiguousSequence = message.EventAck.ContiguousSequence,
                        AcceptedEventIds = message.EventAck.AcceptedEventIds.Select(Ulid.Parse).ToArray(),
                        RejectedEventIds = message.EventAck.RejectedEventIds.Select(Ulid.Parse).ToArray()
                    });
                }
                else if (message.Command != null)
                {
                    await _commands.Writer.WriteAsync(GrpcControlPlaneMapper.ToModel(message.Command), cancellationToken);
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
        catch (Exception exception)
        {
            foreach (var completion in _acknowledgements.Values)
                completion.TrySetException(exception);
        }
    }

    private async ValueTask WriteAsync(AgentMessage message, CancellationToken cancellationToken)
    {
        await _writeGate.WaitAsync(cancellationToken);
        try { await _call.RequestStream.WriteAsync(message, cancellationToken); }
        finally { _writeGate.Release(); }
    }

    private async ValueTask DisposeConnectionAsync()
    {
        if (_call != null)
        {
            try { await _call.RequestStream.CompleteAsync(); } catch { }
            _call.Dispose();
            _call = null;
        }
        _channel?.Dispose();
        _channel = null;
        _reader = null;
    }

    public async ValueTask DisposeAsync()
    {
        await DisposeConnectionAsync();
        _connectionGate.Dispose();
        _writeGate.Dispose();
    }
}
