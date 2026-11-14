namespace Mule.ControlPlane.Tests;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Server;

public sealed class ControlPlaneServerInfrastructureTests
{
    [Fact]
    public async Task CommandSignalSupportsPulseTimeoutAndCallerCancellation()
    {
        var signal = new ControlPlaneCommandSignal();
        signal.Pulse();
        signal.Pulse();
        await signal.WaitAsync(TimeSpan.FromHours(1), CancellationToken.None);
        await signal.WaitAsync(TimeSpan.FromMilliseconds(1), CancellationToken.None);

        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            signal.WaitAsync(TimeSpan.FromHours(1), cancelled.Token).AsTask());
    }

    [Fact]
    public async Task CommandSourceWaitsClaimsAndStopsOnCancellation()
    {
        var store = new RecordingStore();
        var signal = new ControlPlaneCommandSignal();
        var source = new ControlPlaneCommandSource(
            store,
            signal,
            TimeProvider.System,
            Options.Create(new MuleControlPlaneServerOptions
            {
                CommandBatchSize = 0,
                CommandPollInterval = TimeSpan.Zero
            }));
        using var cancellation = new CancellationTokenSource();
        var identity = Identity();
        var read = Task.Run(async () =>
        {
            await foreach (var command in source.ReadAsync(identity, cancellation.Token))
            {
                cancellation.Cancel();
                return command;
            }
            return null;
        });

        await WaitUntilAsync(() => store.Claims > 0, TimeSpan.FromSeconds(2));
        store.Next = Command(identity);
        signal.Pulse();

        var result = await read.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.NotNull(result);
        Assert.Equal(1, store.LastBatchSize);
    }

    [Fact]
    public async Task CommandSourceValidatesDependenciesAndAgent()
    {
        var store = new RecordingStore();
        var signal = new ControlPlaneCommandSignal();
        var options = Options.Create(new MuleControlPlaneServerOptions());

        Assert.Throws<ArgumentNullException>(() => new ControlPlaneCommandSource(null, signal, TimeProvider.System, options));
        Assert.Throws<ArgumentNullException>(() => new ControlPlaneCommandSource(store, null, TimeProvider.System, options));
        Assert.Throws<ArgumentNullException>(() => new ControlPlaneCommandSource(store, signal, null, options));
        Assert.Throws<ArgumentNullException>(() => new ControlPlaneCommandSource(store, signal, TimeProvider.System, null));

        var source = new ControlPlaneCommandSource(store, signal, TimeProvider.System, options);
        await Assert.ThrowsAsync<ArgumentNullException>(async () =>
        {
            await foreach (var _ in source.ReadAsync(null)) { }
        });

        using var alreadyCancelled = new CancellationTokenSource();
        alreadyCancelled.Cancel();
        var values = new List<ControlPlaneCommandEnvelope>();
        await foreach (var value in source.ReadAsync(Identity(), alreadyCancelled.Token)) values.Add(value);
        Assert.Empty(values);
    }

    [Fact]
    public void RegistrationBuilderValidatesInputsAndChainsConfiguration()
    {
        Assert.Throws<ArgumentNullException>(() => new ControlPlaneRegistrationBuilder(null));
        var services = new ServiceCollection();
        var builder = new ControlPlaneRegistrationBuilder(services);
        Assert.Same(services, builder.Services);
        Assert.Throws<ArgumentNullException>(() => builder.Configure(null));
        Assert.Same(builder, builder.Configure(options => options.CommandBatchSize = 7));
    }

    private static async Task WaitUntilAsync(Func<bool> predicate, TimeSpan timeout)
    {
        var deadline = DateTimeOffset.UtcNow.Add(timeout);
        while (!predicate())
        {
            if (DateTimeOffset.UtcNow >= deadline) throw new TimeoutException();
            await Task.Delay(5);
        }
    }

    private static ControlPlaneAgentIdentity Identity() => new()
    {
        ServiceId = ServiceId.From("server-infrastructure"),
        InstanceId = InstanceId.From("server-infrastructure-1"),
        Environment = EnvironmentId.From("tests")
    };

    private static ControlPlaneCommandEnvelope Command(ControlPlaneAgentIdentity identity) => new()
    {
        CommandId = Ulid.NewUlid(),
        Kind = ControlPlaneCommandKind.CancelAction,
        ServiceId = identity.ServiceId,
        Environment = identity.Environment,
        PayloadType = ContractType.From("mule.cancel-action.v1"),
        CreatedOnUtc = DateTimeOffset.UtcNow
    };

    private sealed class RecordingStore : IControlPlaneServerStore
    {
        public int Claims;
        public int LastBatchSize;
        public ControlPlaneCommandEnvelope Next;

        public ValueTask<ControlPlaneEventAck> IngestAsync(ControlPlaneAgentIdentity agent, IReadOnlyCollection<ControlPlaneEventEnvelope> events, CancellationToken cancellationToken = default)
            => throw new NotSupportedException();

        public ValueTask RecordHeartbeatAsync(ControlPlaneHeartbeat heartbeat, CancellationToken cancellationToken = default)
            => throw new NotSupportedException();

        public ValueTask<ControlPlaneCommandEnvelope> AddCommandAsync(ControlPlaneCommandEnvelope command, CancellationToken cancellationToken = default)
            => throw new NotSupportedException();

        public ValueTask<IReadOnlyCollection<ControlPlaneCommandEnvelope>> ClaimCommandsAsync(
            ControlPlaneAgentIdentity agent,
            int batchSize,
            DateTimeOffset now,
            CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref Claims);
            LastBatchSize = batchSize;
            var next = Interlocked.Exchange(ref Next, null);
            return ValueTask.FromResult<IReadOnlyCollection<ControlPlaneCommandEnvelope>>(
                next == null ? [] : [next]);
        }

        public ValueTask RecordCommandResultAsync(ControlPlaneCommandResult result, CancellationToken cancellationToken = default)
            => throw new NotSupportedException();

        public ValueTask<ControlPlaneCommandResult> GetCommandResultAsync(Ulid commandId, CancellationToken cancellationToken = default)
            => throw new NotSupportedException();

    }
}
