namespace Mule.ControlPlane.Tests;

using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Agent;

public sealed class ControlPlaneAgentCommandTests
{
    [Fact]
    public async Task AgentRejectsUnauthorizedExpiredAndUnsupportedCommands()
    {
        using var denied = Fixture.Create(authorization: false);
        await denied.ExecuteAsync(Command((ControlPlaneCommandKind)40));
        Assert.Equal("authorization_denied", Assert.Single(denied.Transport.Results).ErrorCode);

        using var expired = Fixture.Create();
        await expired.ExecuteAsync(Command((ControlPlaneCommandKind)41) with { ExpiresOnUtc = DateTimeOffset.UtcNow.AddMinutes(-1) });
        Assert.Equal(ControlPlaneCommandStatus.Expired, Assert.Single(expired.Transport.Results).Status);

        using var unsupported = Fixture.Create();
        await unsupported.ExecuteAsync(Command((ControlPlaneCommandKind)42));
        Assert.Equal("unsupported_command", Assert.Single(unsupported.Transport.Results).ErrorCode);
    }

    [Fact]
    public async Task AgentRejectsAmbiguousAndNonTerminalHandlers()
    {
        var kind = (ControlPlaneCommandKind)43;
        using var ambiguous = Fixture.Create(handlers:
        [
            new StaticHandler(kind, ControlPlaneCommandStatus.Completed),
            new StaticHandler(kind, ControlPlaneCommandStatus.Completed)
        ]);
        await ambiguous.ExecuteAsync(Command(kind));
        Assert.Equal("ambiguous_command_handler", Assert.Single(ambiguous.Transport.Results).ErrorCode);

        using var nonTerminal = Fixture.Create(handlers: [new StaticHandler(kind, ControlPlaneCommandStatus.Dispatched)]);
        await nonTerminal.ExecuteAsync(Command(kind));
        var result = Assert.Single(nonTerminal.Transport.Results);
        Assert.Equal(ControlPlaneCommandStatus.Failed, result.Status);
        Assert.Equal("invalid_handler_result", result.ErrorCode);
    }

    [Fact]
    public async Task AgentConvertsHandlerExceptionsToFailedResults()
    {
        var kind = (ControlPlaneCommandKind)44;
        using var fixture = Fixture.Create(handlers: [new ThrowingHandler(kind)]);

        await fixture.ExecuteAsync(Command(kind));

        var result = Assert.Single(fixture.Transport.Results);
        Assert.Equal(ControlPlaneCommandStatus.Failed, result.Status);
        Assert.Equal("execution_failed", result.ErrorCode);
        Assert.Equal("handler failed", result.Message);
    }

    [Theory]
    [InlineData(ControlPlaneCommandStatus.Completed)]
    [InlineData(ControlPlaneCommandStatus.Failed)]
    [InlineData(ControlPlaneCommandStatus.Rejected)]
    [InlineData(ControlPlaneCommandStatus.Expired)]
    public async Task AgentPreservesEveryTerminalHandlerResult(ControlPlaneCommandStatus status)
    {
        var kind = (ControlPlaneCommandKind)45;
        using var fixture = Fixture.Create(handlers: [new StaticHandler(kind, status, [1, 2])]);

        await fixture.ExecuteAsync(Command(kind));

        var result = Assert.Single(fixture.Transport.Results);
        Assert.Equal(status, result.Status);
        Assert.Equal([1, 2], result.Payload);
    }

    [Fact]
    public async Task AgentReusesDurableReceiptWithTheLatestDispatchToken()
    {
        var kind = (ControlPlaneCommandKind)46;
        var handler = new StaticHandler(kind, ControlPlaneCommandStatus.Completed);
        using var fixture = Fixture.Create(handlers: [handler]);
        var command = Command(kind);
        await fixture.ExecuteAsync(command);
        var nextToken = Ulid.NewUlid();

        await fixture.ExecuteAsync(command with { DispatchToken = nextToken });

        Assert.Equal(1, handler.Executions);
        Assert.Equal(2, fixture.Transport.Results.Count);
        Assert.Equal(nextToken, fixture.Transport.Results[1].DispatchToken);
    }

    private static ControlPlaneCommandEnvelope Command(ControlPlaneCommandKind kind) => new()
    {
        CommandId = Ulid.NewUlid(),
        Kind = kind,
        ServiceId = ServiceId.From("agent"),
        Environment = EnvironmentId.From("test"),
        PayloadType = ContractType.From("mule.test-command.v1"),
        CreatedOnUtc = DateTimeOffset.UtcNow,
        DispatchToken = Ulid.NewUlid()
    };

    private sealed class Fixture : IDisposable
    {
        private static readonly MethodInfo ExecuteCommand = typeof(ControlPlaneAgentHostedService)
            .GetMethod("ExecuteCommandAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
        private readonly ServiceProvider _provider;
        private readonly string _directory;

        private Fixture(ServiceProvider provider, string directory, ControlPlaneAgentHostedService service, RecordingTransport transport)
        {
            _provider = provider;
            _directory = directory;
            Service = service;
            Transport = transport;
        }

        public ControlPlaneAgentHostedService Service { get; }
        public RecordingTransport Transport { get; }

        public static Fixture Create(bool authorization = true, IReadOnlyCollection<IControlPlaneCommandHandler> handlers = null)
        {
            var directory = Path.Combine(Path.GetTempPath(), "mule-control-plane-tests", Guid.NewGuid().ToString());
            Directory.CreateDirectory(directory);
            var identity = new ControlPlaneAgentIdentity
            {
                ServiceId = ServiceId.From("agent"),
                Environment = EnvironmentId.From("test"),
                InstanceId = InstanceId.From("agent-1")
            };
            var options = Options.Create(new MuleControlPlaneAgentOptions
            {
                Identity = identity,
                JournalPath = Path.Combine(directory, "journal.jsonl")
            });
            var services = new ServiceCollection();
            foreach (var handler in handlers ?? [])
                services.AddSingleton(typeof(IControlPlaneCommandHandler), handler);
            var provider = services.BuildServiceProvider();
            var transport = new RecordingTransport();
            var receipts = new ControlPlaneCommandReceiptStore(options);
            var service = new ControlPlaneAgentHostedService(
                new EmptyJournal(),
                transport,
                new StaticAuthorization(authorization),
                receipts,
                new ControlPlaneJournalSignal(),
                provider.GetRequiredService<IServiceScopeFactory>(),
                options,
                TimeProvider.System,
                NullLogger<ControlPlaneAgentHostedService>.Instance);
            return new Fixture(provider, directory, service, transport);
        }

        public async Task ExecuteAsync(ControlPlaneCommandEnvelope command)
        {
            var pending = (ValueTask)ExecuteCommand.Invoke(Service, [command, CancellationToken.None])!;
            await pending;
        }

        public void Dispose()
        {
            _provider.Dispose();
            Directory.Delete(_directory, true);
        }
    }

    private sealed class StaticAuthorization(bool allowed) : IControlPlaneAuthorizationPolicy
    {
        public ValueTask<bool> CanExecuteAsync(ControlPlaneCommandEnvelope command, CancellationToken cancellationToken = default)
            => ValueTask.FromResult(allowed);
    }

    private sealed class StaticHandler(ControlPlaneCommandKind kind, ControlPlaneCommandStatus status, byte[] payload = null)
        : IControlPlaneCommandHandler
    {
        public int Executions { get; private set; }
        public ControlPlaneCommandKind Kind => kind;

        public ValueTask<ControlPlaneCommandExecutionResult> ExecuteAsync(ControlPlaneCommandEnvelope command, CancellationToken cancellationToken = default)
        {
            Executions++;
            return ValueTask.FromResult(new ControlPlaneCommandExecutionResult(status, "handler-code", "handler-message", payload));
        }
    }

    private sealed class ThrowingHandler(ControlPlaneCommandKind kind) : IControlPlaneCommandHandler
    {
        public ControlPlaneCommandKind Kind => kind;
        public ValueTask<ControlPlaneCommandExecutionResult> ExecuteAsync(ControlPlaneCommandEnvelope command, CancellationToken cancellationToken = default)
            => throw new InvalidOperationException("handler failed");
    }

    private sealed class RecordingTransport : IControlPlaneTransport
    {
        public List<ControlPlaneCommandResult> Results { get; } = [];
        public ValueTask<ControlPlaneEventAck> SendEventsAsync(ControlPlaneAgentIdentity agent, IReadOnlyCollection<ControlPlaneEventEnvelope> events, CancellationToken cancellationToken = default)
            => ValueTask.FromResult(new ControlPlaneEventAck());
        public ValueTask SendHeartbeatAsync(ControlPlaneHeartbeat heartbeat, CancellationToken cancellationToken = default) => ValueTask.CompletedTask;
        public async IAsyncEnumerable<ControlPlaneCommandEnvelope> ReadCommandsAsync(ControlPlaneAgentIdentity agent, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await Task.CompletedTask;
            yield break;
        }
        public ValueTask SendCommandResultAsync(ControlPlaneCommandResult result, CancellationToken cancellationToken = default)
        {
            Results.Add(result);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class EmptyJournal : IControlPlaneJournal
    {
        public ValueTask<ControlPlaneEventEnvelope> AppendAsync(ControlPlaneEventEnvelope envelope, CancellationToken cancellationToken = default) => ValueTask.FromResult(envelope);
        public ValueTask<IReadOnlyCollection<ControlPlaneEventEnvelope>> ReadPendingAsync(int batchSize, CancellationToken cancellationToken = default) => ValueTask.FromResult<IReadOnlyCollection<ControlPlaneEventEnvelope>>([]);
        public ValueTask AcknowledgeAsync(ControlPlaneEventAck acknowledgement, CancellationToken cancellationToken = default) => ValueTask.CompletedTask;
        public ValueTask<ControlPlaneJournalState> GetStateAsync(CancellationToken cancellationToken = default) => ValueTask.FromResult(new ControlPlaneJournalState(0, 0, null));
    }
}
