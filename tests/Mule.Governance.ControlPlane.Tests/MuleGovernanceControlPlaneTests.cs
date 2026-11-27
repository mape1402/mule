namespace Mule.Governance.ControlPlane.Tests;

using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Mule.ControlPlane;
using Mule.ControlPlane.Agent;
using Mule.ControlPlane.Server;
using Mule.Governance;

public sealed class MuleGovernanceControlPlaneTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 27, 20, 0, 0, TimeSpan.Zero);
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    [Fact]
    public void RegistrationAddsAgentCapabilityHandlersPublisherProjectionAndModule()
    {
        var agentServices = new ServiceCollection();
        agentServices.AddSingleton<TimeProvider>(new FixedTimeProvider());
        agentServices.AddOptions<MuleControlPlaneAgentOptions>().Configure(options => options.Identity = Identity());
        new AgentBuilder(agentServices).UseMuleGovernance(options => options.SnapshotInterval = TimeSpan.FromSeconds(9));
        using var agent = agentServices.BuildServiceProvider();

        var options = agent.GetRequiredService<IOptions<MuleControlPlaneAgentOptions>>().Value;
        Assert.Contains(MuleGovernanceControlPlaneContracts.Capability, options.Identity.Capabilities);
        Assert.Single(agentServices.Where(item => item.ServiceType == typeof(IMuleGovernanceObserver)));
        Assert.Equal(3, agentServices.Count(item => item.ServiceType == typeof(IControlPlaneCommandHandler)));
        Assert.Equal(TimeSpan.FromSeconds(9), agent.GetRequiredService<IOptions<MuleGovernanceControlPlaneOptions>>().Value.SnapshotInterval);

        var serverServices = new ServiceCollection();
        serverServices.AddMuleControlPlane(builder => builder.UseMuleGovernance(value => value.MaximumRecentEvents = 7));
        using var server = serverServices.BuildServiceProvider();
        var module = Assert.Single(server.GetServices<IControlPlaneModule>());
        Assert.Equal("Mule Governance", module.Name);
        Assert.Equal(3, module.EventTypes.Count);
        Assert.Contains(ControlPlaneCommandKind.Extension, module.CommandKinds);
        Assert.Equal(7, server.GetRequiredService<IOptions<MuleGovernanceControlPlaneOptions>>().Value.MaximumRecentEvents);
        Assert.Same(
            server.GetRequiredService<IMuleGovernanceControlPlaneQueryService>(),
            server.GetServices<IControlPlaneEventProjector>().OfType<MuleGovernanceControlPlaneProjection>().Single());

        Assert.Throws<ArgumentNullException>(() => MuleGovernanceControlPlaneRegistrationExtensions.UseMuleGovernance((IControlPlaneAgentBuilder)null));
        Assert.Throws<ArgumentNullException>(() => MuleGovernanceControlPlaneRegistrationExtensions.UseMuleGovernance((IControlPlaneRegistrationBuilder)null));

        var identitylessServices = new ServiceCollection();
        identitylessServices.AddOptions<MuleControlPlaneAgentOptions>();
        new AgentBuilder(identitylessServices).UseMuleGovernance();
        using var identityless = identitylessServices.BuildServiceProvider();
        Assert.Null(identityless.GetRequiredService<IOptions<MuleControlPlaneAgentOptions>>().Value.Identity);
    }

    [Fact]
    public async Task ObserverPublishesTypedEventsWithActionContextAndSignalsDelivery()
    {
        var journal = new RecordingJournal();
        var signal = new ControlPlaneJournalSignal();
        var observer = new MuleGovernanceControlPlaneObserver(
            journal,
            signal,
            Options.Create(new MuleControlPlaneAgentOptions { Identity = Identity() }),
            new FixedTimeProvider());
        var action = Action();
        action.Metadata = "{\"region\":\"north\"}";

        await observer.OnThrottledAsync(action, MuleGovernancePolicyKey.ForLane("billing"), "rate-limit", Now.AddSeconds(2));
        await observer.OnCircuitOpenedAsync(action, MuleGovernancePolicyKey.Default, Now.AddMinutes(1));

        Assert.Equal(2, journal.Events.Count);
        Assert.Equal(MuleGovernanceControlPlaneContracts.Throttled, journal.Events[0].PayloadType);
        Assert.Equal(MuleGovernanceControlPlaneContracts.CircuitOpened, journal.Events[1].PayloadType);
        Assert.Equal(action.Id, journal.Events[0].ActionId);
        Assert.Equal("north", journal.Events[0].Metadata["region"]);
        Assert.Equal(Now, journal.Events[0].OccurredOnUtc);
        var payload = JsonSerializer.Deserialize<MuleGovernanceEventPayload>(journal.Events[0].Payload, Json);
        Assert.Equal("tenant-a", payload.Tenant);
        Assert.Equal("invoice-42", payload.Resource);
        await signal.WaitAsync(TimeSpan.FromSeconds(1), CancellationToken.None);

        action.Metadata = "not-json";
        await observer.OnThrottledAsync(action, MuleGovernancePolicyKey.Default, "paused", Now.AddSeconds(1));
        Assert.Empty(journal.Events[^1].Metadata);
        action.Metadata = null;
        await observer.OnThrottledAsync(action, MuleGovernancePolicyKey.Default, "paused", Now.AddSeconds(1));
        Assert.Empty(journal.Events[^1].Metadata);
        action.Metadata = "null";
        action.Tenant = null;
        action.Resource = null;
        await observer.OnThrottledAsync(action, MuleGovernancePolicyKey.Default, "paused", Now.AddSeconds(1));
        var emptyContext = JsonSerializer.Deserialize<MuleGovernanceEventPayload>(journal.Events[^1].Payload, Json);
        Assert.Null(emptyContext.Tenant);
        Assert.Null(emptyContext.Resource);
        Assert.Empty(journal.Events[^1].Metadata);

        Assert.Throws<ArgumentNullException>(() => new MuleGovernanceControlPlaneObserver(null, signal, Options.Create(new MuleControlPlaneAgentOptions { Identity = Identity() }), new FixedTimeProvider()));
        Assert.Throws<ArgumentNullException>(() => new MuleGovernanceControlPlaneObserver(journal, null, Options.Create(new MuleControlPlaneAgentOptions { Identity = Identity() }), new FixedTimeProvider()));
        Assert.Throws<InvalidOperationException>(() => new MuleGovernanceControlPlaneObserver(journal, signal, Options.Create(new MuleControlPlaneAgentOptions()), new FixedTimeProvider()));
        Assert.Throws<InvalidOperationException>(() => new MuleGovernanceControlPlaneObserver(journal, signal, null, new FixedTimeProvider()));
        Assert.Throws<ArgumentNullException>(() => new MuleGovernanceControlPlaneObserver(journal, signal, Options.Create(new MuleControlPlaneAgentOptions { Identity = Identity() }), null));
    }

    [Fact]
    public async Task SnapshotPublisherSerializesDiagnosticsAndValidatesDependencies()
    {
        var journal = new RecordingJournal();
        var signal = new ControlPlaneJournalSignal();
        var diagnostics = new FixedDiagnostics();
        var publisher = new MuleGovernanceSnapshotPublisher(
            diagnostics,
            journal,
            signal,
            Options.Create(new MuleControlPlaneAgentOptions { Identity = Identity() }),
            Options.Create(new MuleGovernanceControlPlaneOptions()),
            new FixedTimeProvider());

        await publisher.PublishAsync();

        var envelope = Assert.Single(journal.Events);
        Assert.Equal(MuleGovernanceControlPlaneContracts.Snapshot, envelope.PayloadType);
        var payload = JsonSerializer.Deserialize<MuleGovernanceSnapshotPayload>(envelope.Payload, Json);
        var policy = Assert.Single(payload.Policies);
        Assert.Equal("default", policy.Key);
        Assert.Equal(4, policy.ConcurrencyLimit);
        await signal.WaitAsync(TimeSpan.FromSeconds(1), CancellationToken.None);
        await publisher.RunAsync(new CancellationToken(true));

        foreach (var interval in new[] { TimeSpan.FromMilliseconds(1), TimeSpan.FromSeconds(1) })
        {
            var backgroundJournal = new RecordingJournal();
            var background = new MuleGovernanceSnapshotPublisher(
                diagnostics,
                backgroundJournal,
                new ControlPlaneJournalSignal(),
                Options.Create(new MuleControlPlaneAgentOptions { Identity = Identity() }),
                Options.Create(new MuleGovernanceControlPlaneOptions { SnapshotInterval = interval }),
                TimeProvider.System);
            await background.StartAsync(CancellationToken.None);
            await WaitUntilAsync(() => backgroundJournal.Events.Count > 0);
            await background.StopAsync(CancellationToken.None);
            Assert.NotEmpty(backgroundJournal.Events);
        }

        var identity = Options.Create(new MuleControlPlaneAgentOptions { Identity = Identity() });
        var control = Options.Create(new MuleGovernanceControlPlaneOptions());
        var time = new FixedTimeProvider();
        Assert.Throws<ArgumentNullException>(() => new MuleGovernanceSnapshotPublisher(null, journal, signal, identity, control, time));
        Assert.Throws<ArgumentNullException>(() => new MuleGovernanceSnapshotPublisher(diagnostics, null, signal, identity, control, time));
        Assert.Throws<ArgumentNullException>(() => new MuleGovernanceSnapshotPublisher(diagnostics, journal, null, identity, control, time));
        Assert.Throws<InvalidOperationException>(() => new MuleGovernanceSnapshotPublisher(diagnostics, journal, signal, Options.Create(new MuleControlPlaneAgentOptions()), control, time));
        Assert.Throws<InvalidOperationException>(() => new MuleGovernanceSnapshotPublisher(diagnostics, journal, signal, null, control, time));
        Assert.Throws<ArgumentNullException>(() => new MuleGovernanceSnapshotPublisher(diagnostics, journal, signal, identity, null, time));
        Assert.Throws<ArgumentNullException>(() => new MuleGovernanceSnapshotPublisher(diagnostics, journal, signal, identity, control, null));
    }

    [Fact]
    public async Task ProjectionKeepsLatestSnapshotsBoundsEventsAndAppliesFilters()
    {
        var projection = new MuleGovernanceControlPlaneProjection(
            Options.Create(new MuleGovernanceControlPlaneOptions { MaximumRecentEvents = 2 }),
            new FixedTimeProvider());
        var orders = Identity();
        var payments = Identity() with
        {
            ServiceId = ServiceId.From("payments"),
            Environment = EnvironmentId.From("prod"),
            InstanceId = InstanceId.From("payments-1")
        };
        var first = Snapshot("default", active: 2, paused: false, openUntil: Now.AddMinutes(5), admitted: 10, throttled: 3);
        await projection.ProjectAsync(Envelope(orders, 2, MuleGovernanceControlPlaneContracts.Snapshot, first));
        await projection.ProjectAsync(Envelope(orders, 1, MuleGovernanceControlPlaneContracts.Snapshot, Snapshot("stale")));
        await projection.ProjectAsync(Envelope(payments, 1, MuleGovernanceControlPlaneContracts.Snapshot, Snapshot("lane:billing", paused: true)));
        await projection.ProjectAsync(Envelope(orders, 3, MuleGovernanceControlPlaneContracts.Throttled, Event("first")));
        await projection.ProjectAsync(Envelope(orders, 4, MuleGovernanceControlPlaneContracts.CircuitOpened, Event("second")));
        await projection.ProjectAsync(Envelope(payments, 2, MuleGovernanceControlPlaneContracts.Throttled, Event("third")));

        var all = await projection.GetDashboardAsync();
        Assert.Equal(2, all.Policies);
        Assert.Equal(2, all.Active);
        Assert.Equal(1, all.Paused);
        Assert.Equal(1, all.OpenCircuits);
        Assert.Equal(13, all.Admitted);
        Assert.Equal(4, all.Throttled);
        Assert.Equal(2, all.RecentEvents.Count);
        Assert.Equal(2, all.RejectedByCircuit);
        Assert.DoesNotContain(all.Agents.SelectMany(x => x.Policies), x => x.Key == "stale");
        var agent = Assert.Single(all.Agents.Where(x => x.ServiceId == orders.ServiceId));
        Assert.Equal(orders.InstanceId, agent.InstanceId);
        var recent = all.RecentEvents.Single(x => x.ServiceId == payments.ServiceId);
        Assert.Equal(payments.InstanceId, recent.InstanceId);
        Assert.Equal(MuleGovernanceControlPlaneContracts.Throttled, recent.Type);
        Assert.Equal("third", recent.Event.Reason);
        var filtered = await projection.GetDashboardAsync(ServiceId.From("orders"), EnvironmentId.From("test"));
        Assert.Single(filtered.Agents);
        Assert.Single(filtered.RecentEvents);
        Assert.Empty((await projection.GetDashboardAsync(ServiceId.From("missing"))).Agents);
        Assert.True(projection.CanProject(MuleGovernanceControlPlaneContracts.Snapshot));
        Assert.False(projection.CanProject(ContractType.From("mule.unknown.v1")));

        await projection.ProjectAsync(Envelope(orders, 5, ContractType.From("mule.unknown.v1"), Event("ignored")));
        Assert.Throws<ArgumentNullException>(() => projection.ProjectAsync(null));
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        Assert.Throws<OperationCanceledException>(() => projection.ProjectAsync(Envelope(orders, 6, MuleGovernanceControlPlaneContracts.Snapshot, first), cancelled.Token));
        Assert.Throws<OperationCanceledException>(() => projection.GetDashboardAsync(cancellationToken: cancelled.Token));
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await projection.ProjectAsync(
            Envelope(orders, 7, MuleGovernanceControlPlaneContracts.Snapshot, null)));

        var minimum = new MuleGovernanceControlPlaneProjection(
            Options.Create(new MuleGovernanceControlPlaneOptions { MaximumRecentEvents = 0 }),
            new FixedTimeProvider());
        await minimum.ProjectAsync(Envelope(orders, 1, MuleGovernanceControlPlaneContracts.Throttled, Event("one")));
        await minimum.ProjectAsync(Envelope(orders, 2, MuleGovernanceControlPlaneContracts.Throttled, Event("two")));
        Assert.Single((await minimum.GetDashboardAsync()).RecentEvents);
        Assert.Throws<ArgumentNullException>(() => new MuleGovernanceControlPlaneProjection(
            Options.Create(new MuleGovernanceControlPlaneOptions()), null));
        Assert.NotNull(new MuleGovernanceControlPlaneProjection(null, new FixedTimeProvider()));
    }

    [Fact]
    public async Task CommandHandlersExecuteEveryOperationAndRejectInvalidPayloads()
    {
        var manager = new RecordingManager();
        IControlPlaneCommandHandler[] handlers =
        [
            new SetMuleGovernanceLimitCommandHandler(manager),
            new SetMuleGovernancePausedCommandHandler(manager),
            new ResetMuleGovernanceCircuitCommandHandler(manager)
        ];
        var requests = new object[]
        {
            new MuleGovernanceSetLimitCommand("default", 8),
            new MuleGovernanceSetPausedCommand("default", true),
            new MuleGovernanceResetCircuitCommand("default")
        };

        for (var index = 0; index < handlers.Length; index++)
        {
            Assert.Equal(ControlPlaneCommandKind.Extension, handlers[index].Kind);
            var result = await handlers[index].ExecuteAsync(Command(handlers[index].CommandType, requests[index]));
            Assert.Equal(ControlPlaneCommandStatus.Completed, result.Status);
        }
        Assert.Equal(["limit:default:8", "paused:default:True", "reset:default"], manager.Operations);
        var resumed = await handlers[1].ExecuteAsync(Command(
            MuleGovernanceControlPlaneContracts.SetPaused,
            new MuleGovernanceSetPausedCommand("default", false)));
        Assert.Contains("resumed", resumed.Message, StringComparison.OrdinalIgnoreCase);

        var malformed = Command(MuleGovernanceControlPlaneContracts.SetLimit, new { }) with { Payload = [0xff] };
        Assert.Equal("invalid_command", (await handlers[0].ExecuteAsync(malformed)).ErrorCode);
        var empty = malformed with { Payload = JsonSerializer.SerializeToUtf8Bytes<object>(null, Json) };
        Assert.Equal("invalid_command", (await handlers[0].ExecuteAsync(empty)).ErrorCode);

        manager.Exception = new ArgumentException("bad key");
        Assert.Equal("invalid_policy", (await handlers[2].ExecuteAsync(Command(
            MuleGovernanceControlPlaneContracts.ResetCircuit,
            new MuleGovernanceResetCircuitCommand("bad")))).ErrorCode);
        manager.Exception = new KeyNotFoundException("missing");
        Assert.Equal("policy_not_found", (await handlers[2].ExecuteAsync(Command(
            MuleGovernanceControlPlaneContracts.ResetCircuit,
            new MuleGovernanceResetCircuitCommand("missing")))).ErrorCode);
        Assert.Throws<ArgumentNullException>(() => new SetMuleGovernanceLimitCommandHandler(null));
    }

    private static DurableAction Action() => new()
    {
        Id = Ulid.NewUlid(),
        Key = ActionKey.From("billing.capture.v1"),
        Lane = "billing",
        Tenant = TenantKey.From("tenant-a"),
        Resource = ResourceKey.From("invoice-42"),
        CorrelationId = "trace-42"
    };

    private static MuleGovernanceSnapshotPayload Snapshot(
        string key,
        int active = 0,
        bool paused = false,
        DateTimeOffset? openUntil = null,
        long admitted = 3,
        long throttled = 1) => new(
        [new(key, active, 4, 2, 0, openUntil, admitted, throttled, 1, paused)],
        Now);

    private static MuleGovernanceEventPayload Event(string reason) => new(
        Ulid.NewUlid().ToString(), "billing.capture.v1", "billing", "tenant-a", "invoice-42",
        "default", reason, Now.AddSeconds(5));

    private static ControlPlaneEventEnvelope Envelope(
        ControlPlaneAgentIdentity identity,
        long sequence,
        ContractType type,
        object payload) => new()
    {
        EventId = Ulid.NewUlid(),
        Agent = identity,
        Sequence = sequence,
        Kind = ControlPlaneEventKind.Extension,
        PayloadType = type,
        Payload = JsonSerializer.SerializeToUtf8Bytes(payload, Json),
        OccurredOnUtc = Now.AddSeconds(sequence)
    };

    private static ControlPlaneCommandEnvelope Command(ContractType type, object payload) => new()
    {
        CommandId = Ulid.NewUlid(),
        Kind = ControlPlaneCommandKind.Extension,
        ServiceId = ServiceId.From("orders"),
        Environment = EnvironmentId.From("test"),
        PayloadType = type,
        Payload = JsonSerializer.SerializeToUtf8Bytes(payload, Json),
        CreatedOnUtc = Now
    };

    private static ControlPlaneAgentIdentity Identity() => new()
    {
        ServiceId = ServiceId.From("orders"),
        Environment = EnvironmentId.From("test"),
        InstanceId = InstanceId.From("orders-1"),
        ApplicationVersion = "4.0.0"
    };

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        while (!condition())
            await Task.Delay(10, timeout.Token);
    }

    private sealed class AgentBuilder(IServiceCollection services) : IControlPlaneAgentBuilder
    {
        public IServiceCollection Services { get; } = services;
    }

    private sealed class FixedTimeProvider : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => Now;
    }

    private sealed class FixedDiagnostics : IMuleGovernanceDiagnostics
    {
        public MuleGovernanceSnapshot GetSnapshot() => new(
            [new(MuleGovernancePolicyKey.Default, 1, 4, 2, 0, null, 3, 1, 0, false)],
            Now);
    }

    private sealed class RecordingManager : IMuleGovernanceManager
    {
        public List<string> Operations { get; } = [];
        public Exception Exception { get; set; }

        public ValueTask SetConcurrencyLimitAsync(MuleGovernancePolicyKey key, int? limit, CancellationToken cancellationToken = default)
        {
            ThrowIfNeeded();
            Operations.Add($"limit:{key.Value}:{limit}");
            return ValueTask.CompletedTask;
        }

        public ValueTask SetPausedAsync(MuleGovernancePolicyKey key, bool paused, CancellationToken cancellationToken = default)
        {
            ThrowIfNeeded();
            Operations.Add($"paused:{key.Value}:{paused}");
            return ValueTask.CompletedTask;
        }

        public ValueTask ResetCircuitAsync(MuleGovernancePolicyKey key, CancellationToken cancellationToken = default)
        {
            ThrowIfNeeded();
            Operations.Add($"reset:{key.Value}");
            return ValueTask.CompletedTask;
        }

        private void ThrowIfNeeded()
        {
            if (Exception != null) throw Exception;
        }
    }

    private sealed class RecordingJournal : IControlPlaneJournal
    {
        public List<ControlPlaneEventEnvelope> Events { get; } = [];

        public ValueTask<ControlPlaneEventEnvelope> AppendAsync(ControlPlaneEventEnvelope envelope, CancellationToken cancellationToken = default)
        {
            Events.Add(envelope);
            return ValueTask.FromResult(envelope);
        }

        public ValueTask<IReadOnlyCollection<ControlPlaneEventEnvelope>> ReadPendingAsync(int batchSize, CancellationToken cancellationToken = default)
            => ValueTask.FromResult<IReadOnlyCollection<ControlPlaneEventEnvelope>>(Events);

        public ValueTask AcknowledgeAsync(ControlPlaneEventAck acknowledgement, CancellationToken cancellationToken = default)
            => ValueTask.CompletedTask;

        public ValueTask<ControlPlaneJournalState> GetStateAsync(CancellationToken cancellationToken = default)
            => ValueTask.FromResult(new ControlPlaneJournalState(0, Events.Count, Events.FirstOrDefault()?.OccurredOnUtc));
    }
}
