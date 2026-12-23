namespace Mule.ControlPlane.Tests;

using System.Collections.Concurrent;
using System.Reflection;
using System.Threading.Channels;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Agent;
using Mule.ControlPlane.Server;
using Mule.ControlPlane.Storage.EntityFrameworkCore;
using Mule.ControlPlane.Transport.Grpc;
using Mule.ControlPlane.Transport.Grpc.Protocol;

public sealed class GrpcControlPlaneEdgeTests
{
    [Fact]
    public void ServerRequiresScopeFactory()
    {
        Assert.Throws<ArgumentNullException>(() => new ControlPlaneGrpcService(null));
    }

    [Fact]
    public void LocalReplicaRegistrationValidatesAndDeduplicates()
    {
        Assert.Throws<ArgumentNullException>(() => LocalControlPlaneTransportRegistrationExtensions.AddLocalReplicaTransport(null));
        var services = new ServiceCollection();
        var builder = new TestAgentBuilder(services);

        Assert.Same(builder, builder.AddLocalReplicaTransport());
        builder.AddLocalReplicaTransport();
        var registration = Assert.Single(services.Where(service => service.ServiceType == typeof(IControlPlaneReplicaTransport)));
        Assert.Equal(typeof(Transport.Local.LocalControlPlaneTransport), registration.ImplementationType);
    }

    [Fact]
    public async Task ConnectionRechecksStateAfterAcquiringTheGate()
    {
        var transport = TransportWithoutAddress();
        var gate = GetField<SemaphoreSlim>(transport, "_connectionGate");
        await gate.WaitAsync();
        var method = typeof(GrpcControlPlaneTransport).GetMethod("EnsureConnectedAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var identity = Identity();
        var connection = (ValueTask)method.Invoke(transport, [identity, CancellationToken.None])!;
        var reader = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        SetConnectedState(transport, identity, reader.Task);
        gate.Release();
        await connection;
        reader.SetResult();
        await transport.DisposeAsync();
    }

    [Fact]
    public async Task ReaderCompletesRepeatedAcknowledgements()
    {
        await using var transport = TransportWithoutAddress();
        var pending = GetField<ConcurrentDictionary<string, TaskCompletionSource<ControlPlaneEventAck>>>(transport, "_acknowledgements");
        var first = new TaskCompletionSource<ControlPlaneEventAck>();
        var second = new TaskCompletionSource<ControlPlaneEventAck>();
        var accepted = Ulid.NewUlid();
        var rejected = Ulid.NewUlid();
        pending["first"] = first;
        pending["second"] = second;
        await InvokeReaderAsync(transport, new SequenceReader<ServerMessage>(
            new ServerMessage { EventAck = new EventAckMessage
            {
                BatchId = "first", ContiguousSequence = 1,
                AcceptedEventIds = { accepted.ToString() }, RejectedEventIds = { rejected.ToString() }
            } },
            new ServerMessage { EventAck = new EventAckMessage { BatchId = "second", ContiguousSequence = 2 } }), CancellationToken.None);

        Assert.Equal(1, (await first.Task).ContiguousSequence);
        Assert.Equal(accepted, Assert.Single((await first.Task).AcceptedEventIds));
        Assert.Equal(rejected, Assert.Single((await first.Task).RejectedEventIds));
        Assert.Equal(2, (await second.Task).ContiguousSequence);
    }

    [Fact]
    public async Task ServerRejectsMissingAndEmptyHelloMessages()
    {
        using var server = CreateServer();
        using var channel = CreateChannel(server);
        var client = new ControlPlaneStream.ControlPlaneStreamClient(channel);

        using (var call = client.Connect())
        {
            await call.RequestStream.CompleteAsync();
            var error = await Assert.ThrowsAsync<RpcException>(() => DrainAsync(call.ResponseStream));
            Assert.Equal(StatusCode.InvalidArgument, error.StatusCode);
        }

        using (var call = client.Connect())
        {
            await call.RequestStream.WriteAsync(new AgentMessage { Hello = new HelloMessage() });
            await call.RequestStream.CompleteAsync();
            var error = await Assert.ThrowsAsync<RpcException>(() => DrainAsync(call.ResponseStream));
            Assert.Equal(StatusCode.InvalidArgument, error.StatusCode);
        }

        using (var call = client.Connect())
        {
            await call.RequestStream.WriteAsync(new AgentMessage());
            await call.RequestStream.CompleteAsync();
            var error = await Assert.ThrowsAsync<RpcException>(() => DrainAsync(call.ResponseStream));
            Assert.Equal(StatusCode.InvalidArgument, error.StatusCode);
        }
    }

    [Fact]
    public async Task ServerIgnoresUnknownAgentMessagesAndClosesCleanly()
    {
        using var server = CreateServer();
        using var channel = CreateChannel(server);
        var client = new ControlPlaneStream.ControlPlaneStreamClient(channel);
        using var call = client.Connect();
        await call.RequestStream.WriteAsync(new AgentMessage
        {
            Hello = new HelloMessage { Agent = GrpcControlPlaneMapper.ToMessage(Identity()) }
        });
        Assert.True(await call.ResponseStream.MoveNext());
        Assert.True(call.ResponseStream.Current.HelloAck);
        await call.RequestStream.WriteAsync(new AgentMessage());
        await call.RequestStream.CompleteAsync();

        await DrainAsync(call.ResponseStream);
    }

    [Fact]
    public async Task ServerClosesWhenItsCommandSourceCompletes()
    {
        using var server = CreateServer(emptyCommands: true);
        using var channel = CreateChannel(server);
        var client = new ControlPlaneStream.ControlPlaneStreamClient(channel);
        using var call = client.Connect();
        await call.RequestStream.WriteAsync(new AgentMessage
        {
            Hello = new HelloMessage { Agent = GrpcControlPlaneMapper.ToMessage(Identity()) }
        });

        Assert.True(await call.ResponseStream.MoveNext());
        Assert.False(await call.ResponseStream.MoveNext());
    }

    [Fact]
    public async Task TransportUsesCredentialHeadersChannelFactoryAndDefaultChannelOptions()
    {
        using var server = CreateServer();
        var credentials = new RecordingCredentials();
        var factoryCalls = 0;
        var transport = new GrpcControlPlaneTransport(
            Options.Create(new GrpcControlPlaneOptions
            {
                Address = new Uri("http://localhost"),
                ChannelFactory = (address, options) =>
                {
                    Interlocked.Increment(ref factoryCalls);
                    options.HttpHandler = server.CreateHandler();
                    return GrpcChannel.ForAddress(address, options);
                }
            }),
            credentials);
        try
        {
            await transport.SendHeartbeatAsync(new ControlPlaneHeartbeat
            {
                Agent = Identity(),
                SentOnUtc = DateTimeOffset.UtcNow
            });
            Assert.Equal(1, credentials.Calls);
            Assert.Equal(1, factoryCalls);
        }
        finally
        {
            await transport.DisposeAsync();
        }
    }

    [Fact]
    public async Task TransportValidatesOptionsAndAddress()
    {
        Assert.Throws<ArgumentNullException>(() => new GrpcControlPlaneTransport(null));
        await using var transport = new GrpcControlPlaneTransport(Options.Create(new GrpcControlPlaneOptions()));
        await Assert.ThrowsAsync<InvalidOperationException>(() => transport.SendHeartbeatAsync(new ControlPlaneHeartbeat
        {
            Agent = Identity(),
            SentOnUtc = DateTimeOffset.UtcNow
        }).AsTask());
    }

    [Fact]
    public async Task ReaderHandlesUnknownMessagesCommandsAndUnmatchedAcknowledgements()
    {
        await using var transport = TransportWithoutAddress();
        var command = Command();
        var stream = new SequenceReader<ServerMessage>(
            new ServerMessage(),
            new ServerMessage { EventAck = new EventAckMessage { BatchId = "not-pending" } },
            new ServerMessage { Command = GrpcControlPlaneMapper.ToMessage(command) });

        await InvokeReaderAsync(transport, stream, CancellationToken.None);

        var channel = GetField<Channel<ControlPlaneCommandEnvelope>>(transport, "_commands");
        Assert.True(channel.Reader.TryRead(out var received));
        Assert.Equal(command.CommandId, received.CommandId);
    }

    [Fact]
    public async Task ReaderFailsPendingAcknowledgementsOnErrorAndOrderlyRemoteClose()
    {
        await using var transport = TransportWithoutAddress();
        var pending = GetField<ConcurrentDictionary<string, TaskCompletionSource<ControlPlaneEventAck>>>(transport, "_acknowledgements");
        var failed = new TaskCompletionSource<ControlPlaneEventAck>(TaskCreationOptions.RunContinuationsAsynchronously);
        pending["failed"] = failed;
        var expected = new IOException("network failed");

        var thrown = await Assert.ThrowsAsync<IOException>(() =>
            InvokeReaderAsync(transport, new ThrowingReader<ServerMessage>(expected), CancellationToken.None));
        Assert.Same(expected, thrown);
        Assert.Same(expected, await Assert.ThrowsAsync<IOException>(() => failed.Task));

        pending.Clear();
        var closed = new TaskCompletionSource<ControlPlaneEventAck>(TaskCreationOptions.RunContinuationsAsynchronously);
        pending["closed"] = closed;
        await InvokeReaderAsync(transport, new SequenceReader<ServerMessage>(), CancellationToken.None);
        var closure = await Assert.ThrowsAsync<IOException>(() => closed.Task);
        Assert.Contains("closed", closure.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task ReaderTreatsRequestedCancellationAsNormalCompletion()
    {
        await using var transport = TransportWithoutAddress();
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();

        await InvokeReaderAsync(
            transport,
            new ThrowingReader<ServerMessage>(new OperationCanceledException(cancellation.Token)),
            cancellation.Token);
    }

    [Fact]
    public async Task DisposeConnectionToleratesCompletionAndReaderFailures()
    {
        await using var transport = TransportWithoutAddress();
        var request = new FailingClientWriter();
        var call = new AsyncDuplexStreamingCall<AgentMessage, ServerMessage>(
            request,
            new SequenceReader<ServerMessage>(),
            Task.FromResult(new Metadata()),
            () => Status.DefaultSuccess,
            () => new Metadata(),
            () => request.Disposed = true);
        SetField(transport, "_call", call);
        SetField(transport, "_reader", Task.FromException(new IOException("reader failed")));
        SetField(transport, "_connectionCancellation", new CancellationTokenSource());

        await InvokeDisposeConnectionAsync(transport);

        Assert.True(request.CompleteCalled);
        Assert.True(request.Disposed);
        Assert.Null(GetField<object>(transport, "_call"));
    }

    /// <summary>
    /// Verifies that the command reader stops on cancellation or queue completion and reconnects after reader completion.
    /// </summary>
    [Fact]
    public async Task CommandReaderStopsForCancellationAndCompletedQueueAndReconnectsForCompletedReader()
    {
        var identity = Identity();
        var cancelledTransport = TransportWithoutAddress();
        using (var cancelled = new CancellationTokenSource())
        {
            cancelled.Cancel();
            await using var values = cancelledTransport.ReadCommandsAsync(identity, cancelled.Token).GetAsyncEnumerator(cancelled.Token);
            Assert.False(await values.MoveNextAsync());
        }
        await cancelledTransport.DisposeAsync();

        var readerTransport = TransportWithoutAddress();
        var readerCompletion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        SetConnectedState(readerTransport, identity, readerCompletion.Task);
        await using (var values = readerTransport.ReadCommandsAsync(identity).GetAsyncEnumerator())
        {
            var move = values.MoveNextAsync().AsTask();
            readerCompletion.SetResult();

            var error = await Assert.ThrowsAsync<InvalidOperationException>(() => move);
            Assert.Equal("A Control Plane gRPC address is required.", error.Message);
        }
        await readerTransport.DisposeAsync();

        var queueTransport = TransportWithoutAddress();
        var activeReader = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        SetConnectedState(queueTransport, identity, activeReader.Task);
        GetField<Channel<ControlPlaneCommandEnvelope>>(queueTransport, "_commands").Writer.TryComplete();
        await using (var values = queueTransport.ReadCommandsAsync(identity).GetAsyncEnumerator())
            Assert.False(await values.MoveNextAsync());
        activeReader.SetResult();
        await queueTransport.DisposeAsync();
    }

    [Fact]
    public async Task CommandReaderCompletesWhenWaitingIsCancelled()
    {
        var identity = Identity();
        var transport = TransportWithoutAddress();
        var reader = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        SetConnectedState(transport, identity, reader.Task);
        using var cancellation = new CancellationTokenSource();
        await using (var values = transport.ReadCommandsAsync(identity, cancellation.Token).GetAsyncEnumerator())
        {
            var move = values.MoveNextAsync().AsTask();
            cancellation.Cancel();
            Assert.False(await move);
        }
        reader.SetResult();
        await transport.DisposeAsync();
    }

    [Fact]
    public async Task ConnectionIdentityMismatchForcesAReconnectAttempt()
    {
        var transport = TransportWithoutAddress();
        var activeReader = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        SetConnectedState(transport, Identity(), activeReader.Task);
        var other = Identity() with { InstanceId = InstanceId.From("grpc-edge-2") };
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await using var values = transport.ReadCommandsAsync(other).GetAsyncEnumerator();
            await values.MoveNextAsync();
        });
        activeReader.SetResult();
        await transport.DisposeAsync();
    }

    [Fact]
    public async Task LocalTransportValidatesItsScopeFactoryAndCompletesAnEmptyCommandStream()
    {
        Assert.Throws<ArgumentNullException>(() => new Transport.Local.LocalControlPlaneTransport(null));
        var services = new ServiceCollection();
        services.AddScoped<IControlPlaneCommandSource, EmptyCommandSource>();
        services.AddScoped<IControlPlaneIngestion, RecordingIngestion>();
        await using var provider = services.BuildServiceProvider();
        var transport = new Transport.Local.LocalControlPlaneTransport(provider.GetRequiredService<IServiceScopeFactory>());

        var values = new List<ControlPlaneCommandEnvelope>();
        await foreach (var command in transport.ReadCommandsAsync(Identity())) values.Add(command);

        Assert.Empty(values);
    }

    [Fact]
    public async Task DuplexServerUsesIndependentScopesForIngestionAndCommands()
    {
        using var server = CreateServer(configureServices: services =>
        {
            services.AddScoped<ScopeIdentity>();
            services.AddSingleton<DuplexScopeProbe>();
            services.Replace(ServiceDescriptor.Scoped<IControlPlaneIngestion, ScopedProbeIngestion>());
            services.Replace(ServiceDescriptor.Scoped<IControlPlaneCommandSource, ScopedProbeCommandSource>());
        });
        using var channel = CreateChannel(server);
        var client = new ControlPlaneStream.ControlPlaneStreamClient(channel);
        using var call = client.Connect();
        await call.RequestStream.WriteAsync(new AgentMessage
        {
            Hello = new HelloMessage { Agent = GrpcControlPlaneMapper.ToMessage(Identity()) }
        });
        Assert.True(await call.ResponseStream.MoveNext());

        await call.RequestStream.WriteAsync(new AgentMessage
        {
            Heartbeat = GrpcControlPlaneMapper.ToMessage(new ControlPlaneHeartbeat
            {
                Agent = Identity(),
                SentOnUtc = DateTimeOffset.UtcNow
            })
        });

        var probe = server.Services.GetRequiredService<DuplexScopeProbe>();
        var ingestionScope = await probe.IngestionScope.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var commandScope = await probe.CommandScope.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.NotEqual(ingestionScope, commandScope);
    }

    private static TestServer CreateServer(
        bool emptyCommands = false,
        Action<IServiceCollection> configureServices = null)
    {
#pragma warning disable ASPDEPR004
        var server = new TestServer(new WebHostBuilder()
            .ConfigureServices(services =>
            {
                services.AddMuleControlPlane(controlPlane => controlPlane
                    .UseEntityFrameworkCore(options => options.UseInMemoryDatabase(Guid.NewGuid().ToString()))
                    .UseGrpcServer());
                if (emptyCommands)
                    services.Replace(ServiceDescriptor.Singleton<IControlPlaneCommandSource, EmptyCommandSource>());
                configureServices?.Invoke(services);
            })
            .Configure(app =>
            {
                app.UseRouting();
                app.UseEndpoints(endpoints => endpoints.MapMuleControlPlaneGrpc());
            }));
#pragma warning restore ASPDEPR004
        using var scope = server.Services.CreateScope();
        scope.ServiceProvider.GetRequiredService<ControlPlaneDbContext>().Database.EnsureCreated();
        return server;
    }

    private static GrpcChannel CreateChannel(TestServer server) => GrpcChannel.ForAddress(
        "http://localhost",
        new GrpcChannelOptions { HttpHandler = server.CreateHandler() });

    private static async Task DrainAsync(IAsyncStreamReader<ServerMessage> reader)
    {
        while (await reader.MoveNext()) { }
    }

    private static GrpcControlPlaneTransport TransportWithoutAddress()
        => new(Options.Create(new GrpcControlPlaneOptions()));

    private static async Task InvokeReaderAsync(
        GrpcControlPlaneTransport transport,
        IAsyncStreamReader<ServerMessage> reader,
        CancellationToken cancellationToken)
    {
        var method = typeof(GrpcControlPlaneTransport).GetMethod("ReadServerAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
        await (Task)method.Invoke(transport, [reader, cancellationToken])!;
    }

    private static async ValueTask InvokeDisposeConnectionAsync(GrpcControlPlaneTransport transport)
    {
        var method = typeof(GrpcControlPlaneTransport).GetMethod("DisposeConnectionAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
        await (ValueTask)method.Invoke(transport, null)!;
    }

    private static T GetField<T>(object instance, string name)
        => (T)instance.GetType().GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(instance);

    private static void SetField(object instance, string name, object value)
        => instance.GetType().GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(instance, value);

    private static void SetConnectedState(GrpcControlPlaneTransport transport, ControlPlaneAgentIdentity identity, Task reader)
    {
        SetField(transport, "_call", CreateFakeCall(new FailingClientWriter()));
        SetField(transport, "_reader", reader);
        SetField(transport, "_connectionCancellation", new CancellationTokenSource());
        SetField(transport, "_identity", identity);
    }

    private static AsyncDuplexStreamingCall<AgentMessage, ServerMessage> CreateFakeCall(FailingClientWriter request)
        => new(
            request,
            new SequenceReader<ServerMessage>(),
            Task.FromResult(new Metadata()),
            () => Status.DefaultSuccess,
            () => new Metadata(),
            () => request.Disposed = true);

    private static ControlPlaneAgentIdentity Identity() => new()
    {
        ServiceId = ServiceId.From("grpc-edge"),
        InstanceId = InstanceId.From("grpc-edge-1"),
        Environment = EnvironmentId.From("tests")
    };

    private static ControlPlaneCommandEnvelope Command() => new()
    {
        CommandId = Ulid.NewUlid(),
        Kind = ControlPlaneCommandKind.CancelAction,
        ServiceId = Identity().ServiceId,
        Environment = Identity().Environment,
        PayloadType = ContractType.From("mule.cancel-action.v1"),
        CreatedOnUtc = DateTimeOffset.UtcNow
    };

    private sealed class TestAgentBuilder(IServiceCollection services) : IControlPlaneAgentBuilder
    {
        public IServiceCollection Services { get; } = services;
    }

    private sealed class SequenceReader<T>(params T[] values) : IAsyncStreamReader<T>
    {
        private int _index = -1;
        public T Current { get; private set; }

        public Task<bool> MoveNext(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var index = Interlocked.Increment(ref _index);
            if (index >= values.Length) return Task.FromResult(false);
            Current = values[index];
            return Task.FromResult(true);
        }
    }

    private sealed class ThrowingReader<T>(Exception exception) : IAsyncStreamReader<T>
    {
        public T Current => default;
        public Task<bool> MoveNext(CancellationToken cancellationToken) => Task.FromException<bool>(exception);
    }

    private sealed class FailingClientWriter : IClientStreamWriter<AgentMessage>
    {
        public bool CompleteCalled;
        public bool Disposed;
        public WriteOptions WriteOptions { get; set; }

        public Task CompleteAsync()
        {
            CompleteCalled = true;
            throw new IOException("completion failed");
        }

        public Task WriteAsync(AgentMessage message) => Task.CompletedTask;
    }

    private sealed class RecordingCredentials : IControlPlaneCredentialProvider
    {
        public int Calls;

        public ValueTask<IReadOnlyDictionary<string, string>> GetHeadersAsync(CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref Calls);
            return ValueTask.FromResult<IReadOnlyDictionary<string, string>>(new Dictionary<string, string>
            {
                ["x-control-plane-test"] = "credential"
            });
        }
    }

    private sealed class EmptyCommandSource : IControlPlaneCommandSource
    {
        public async IAsyncEnumerable<ControlPlaneCommandEnvelope> ReadAsync(
            ControlPlaneAgentIdentity agent,
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await Task.CompletedTask;
            yield break;
        }
    }

    private sealed class RecordingIngestion : IControlPlaneIngestion
    {
        public ValueTask<ControlPlaneEventAck> IngestAsync(ControlPlaneAgentIdentity agent, IReadOnlyCollection<ControlPlaneEventEnvelope> events, CancellationToken cancellationToken = default)
            => ValueTask.FromResult(new ControlPlaneEventAck());

        public ValueTask RecordHeartbeatAsync(ControlPlaneHeartbeat heartbeat, CancellationToken cancellationToken = default)
            => ValueTask.CompletedTask;

        public ValueTask RecordCommandResultAsync(ControlPlaneCommandResult result, CancellationToken cancellationToken = default)
            => ValueTask.CompletedTask;
    }

    private sealed class ScopeIdentity
    {
        public Guid Value { get; } = Guid.NewGuid();
    }

    private sealed class DuplexScopeProbe
    {
        public TaskCompletionSource<Guid> IngestionScope { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<Guid> CommandScope { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class ScopedProbeIngestion(ScopeIdentity identity, DuplexScopeProbe probe) : IControlPlaneIngestion
    {
        public ValueTask<ControlPlaneEventAck> IngestAsync(
            ControlPlaneAgentIdentity agent,
            IReadOnlyCollection<ControlPlaneEventEnvelope> events,
            CancellationToken cancellationToken = default)
            => ValueTask.FromResult(new ControlPlaneEventAck());

        public ValueTask RecordHeartbeatAsync(
            ControlPlaneHeartbeat heartbeat,
            CancellationToken cancellationToken = default)
        {
            probe.IngestionScope.TrySetResult(identity.Value);
            return ValueTask.CompletedTask;
        }

        public ValueTask RecordCommandResultAsync(
            ControlPlaneCommandResult result,
            CancellationToken cancellationToken = default)
            => ValueTask.CompletedTask;
    }

    private sealed class ScopedProbeCommandSource(ScopeIdentity identity, DuplexScopeProbe probe) : IControlPlaneCommandSource
    {
        public async IAsyncEnumerable<ControlPlaneCommandEnvelope> ReadAsync(
            ControlPlaneAgentIdentity agent,
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            probe.CommandScope.TrySetResult(identity.Value);
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            yield break;
        }
    }
}
