namespace Mule.ControlPlane.Transport.Grpc;

using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using global::Grpc.Core;
using global::Grpc.Net.Client;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Transport.Grpc.Protocol;

internal sealed class GrpcControlPlaneTransport : IControlPlaneReplicaTransport, IAsyncDisposable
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
    private CancellationTokenSource _connectionCancellation;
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
        while (!cancellationToken.IsCancellationRequested)
        {
            await EnsureConnectedAsync(agent, cancellationToken);
            while (_commands.Reader.TryRead(out var command))
                yield return command;

            var reader = _reader;
            var available = _commands.Reader.WaitToReadAsync(cancellationToken).AsTask();
            var completed = await Task.WhenAny(available, reader);
            if (completed == reader)
            {
                await reader;
                continue;
            }
            bool hasCommands;
            try
            {
                hasCommands = await available;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                hasCommands = false;
            }

            if (!hasCommands)
                yield break;
        }
    }

    public async ValueTask SendCommandResultAsync(ControlPlaneCommandResult result, CancellationToken cancellationToken = default)
    {
        await EnsureConnectedAsync(result.Agent, cancellationToken);
        await WriteAsync(new AgentMessage { CommandResult = GrpcControlPlaneMapper.ToMessage(result) }, cancellationToken);
    }

    private async ValueTask EnsureConnectedAsync(ControlPlaneAgentIdentity agent, CancellationToken cancellationToken)
    {
        if (_call != null && _reader is { IsCompleted: false } && _identity == agent) return;
        await _connectionGate.WaitAsync(cancellationToken);
        try
        {
            if (_call != null && _reader is { IsCompleted: false } && _identity == agent) return;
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
            _connectionCancellation = new CancellationTokenSource();
            _call = new ControlPlaneStream.ControlPlaneStreamClient(_channel)
                .Connect(headers, cancellationToken: _connectionCancellation.Token);
            _identity = agent;
            _reader = ReadServerAsync(_call.ResponseStream, _connectionCancellation.Token);
            await WriteAsync(new AgentMessage { Hello = new HelloMessage { Agent = GrpcControlPlaneMapper.ToMessage(agent) } }, cancellationToken);
        }
        finally
        {
            _connectionGate.Release();
        }
    }

    private static IReadOnlyCollection<Ulid> ParseEventIds(IEnumerable<string> values)
    {
        var result = new List<Ulid>();
        foreach (var value in values)
            result.Add(Ulid.Parse(value));
        return result;
    }

    private async Task ReadServerAsync(IAsyncStreamReader<ServerMessage> reader, CancellationToken cancellationToken)
    {
        try
        {
            while (await reader.MoveNext(cancellationToken))
            {
                var message = reader.Current;
                if (message.EventAck != null)
                {
                    if (_acknowledgements.TryGetValue(message.EventAck.BatchId, out var completion))
                    {
                        var acknowledgement = new ControlPlaneEventAck
                        {
                            ContiguousSequence = message.EventAck.ContiguousSequence,
                            AcceptedEventIds = ParseEventIds(message.EventAck.AcceptedEventIds),
                            RejectedEventIds = ParseEventIds(message.EventAck.RejectedEventIds)
                        };
                        completion.TrySetResult(acknowledgement);
                    }

                    continue;
                }

                if (message.Command != null)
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
            throw;
        }
        finally
        {
            if (!cancellationToken.IsCancellationRequested)
            {
                var exception = new IOException("The Control Plane gRPC stream was closed.");
                foreach (var completion in _acknowledgements.Values)
                    completion.TrySetException(exception);
            }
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
        var call = _call;
        var reader = _reader;
        var cancellation = _connectionCancellation;
        _call = null;
        _reader = null;
        _connectionCancellation = null;
        _identity = null;
        cancellation?.Cancel();
        if (call != null)
        {
            try { await call.RequestStream.CompleteAsync(); } catch { }
            call.Dispose();
        }
        if (reader != null)
        {
            try { await reader; } catch { }
        }
        cancellation?.Dispose();
        _channel?.Dispose();
        _channel = null;
    }

    public async ValueTask DisposeAsync()
    {
        await DisposeConnectionAsync();
        _commands.Writer.TryComplete();
        _connectionGate.Dispose();
        _writeGate.Dispose();
    }
}
