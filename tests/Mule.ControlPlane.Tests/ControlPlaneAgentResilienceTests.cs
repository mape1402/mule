namespace Mule.ControlPlane.Tests;

using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Agent;
using Mule.Lifecycle;

public sealed class ControlPlaneAgentResilienceTests
{
    [Fact]
    public async Task LifecycleObserverMapsNullAndStructuredPayloads()
    {
        var journal = new RecordingJournal();
        var signal = new ControlPlaneJournalSignal();
        var identity = Identity();
        var observer = new ControlPlaneAgentLifecycleObserver(
            journal,
            signal,
            Options.Create(new MuleControlPlaneAgentOptions { Identity = identity }));
        var actionId = Ulid.NewUlid();
        var occurredOn = DateTimeOffset.UtcNow;

        await observer.OnEventAsync(new MuleLifecycleEvent
        {
            Kind = MuleLifecycleEventKind.ActionCreated,
            ActionId = actionId,
            ActionKey = ActionKey.From("agent.null-payload"),
            Lane = "critical",
            CorrelationId = "correlation",
            OccurredOnUtc = occurredOn,
            Metadata = new Dictionary<string, string> { ["tenant"] = "north" }
        });
        await observer.OnEventAsync(new MuleLifecycleEvent
        {
            Kind = MuleLifecycleEventKind.ActionCompleted,
            ActionId = actionId,
            ActionKey = ActionKey.From("agent.structured-payload"),
            OccurredOnUtc = occurredOn,
            Payload = new TestPayload("done")
        });

        Assert.Equal(2, journal.Appended.Count);
        Assert.Empty(journal.Appended[0].Payload);
        Assert.Contains("done", Encoding.UTF8.GetString(journal.Appended[1].Payload), StringComparison.Ordinal);
        using (var payload = JsonDocument.Parse(journal.Appended[1].Payload))
            Assert.Equal("done", payload.RootElement.GetProperty("value").GetString());
        Assert.Equal(identity, journal.Appended[0].Agent);
        Assert.Equal(ContractType.From("mule.actioncreated.v1"), journal.Appended[0].PayloadType);
        Assert.Equal("north", journal.Appended[0].Metadata["tenant"]);

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(1));
        await signal.WaitAsync(TimeSpan.FromHours(1), timeout.Token);
    }

    [Fact]
    public void LifecycleObserverValidatesDependencies()
    {
        var journal = new RecordingJournal();
        var signal = new ControlPlaneJournalSignal();
        var options = Options.Create(new MuleControlPlaneAgentOptions { Identity = Identity() });

        Assert.Throws<ArgumentNullException>(() => new ControlPlaneAgentLifecycleObserver(null, signal, options));
        Assert.Throws<ArgumentNullException>(() => new ControlPlaneAgentLifecycleObserver(journal, null, options));
        Assert.Throws<InvalidOperationException>(() => new ControlPlaneAgentLifecycleObserver(
            journal,
            signal,
            Options.Create(new MuleControlPlaneAgentOptions())));
        Assert.Throws<InvalidOperationException>(() => new ControlPlaneAgentLifecycleObserver(journal, signal, null));
    }

    [Fact]
    public async Task HostedServiceRecoversBothBackgroundLoopsAfterTransientFailures()
    {
        var directory = Path.Combine(Path.GetTempPath(), "mule-control-plane-resilience", Guid.NewGuid().ToString());
        var journal = new ThrowOnceJournal();
        var transport = new ThrowOnceTransport();
        var services = new ServiceCollection().BuildServiceProvider();
        var options = Options.Create(new MuleControlPlaneAgentOptions
        {
            Identity = Identity(),
            JournalPath = Path.Combine(directory, "events.jsonl"),
            BatchSize = 0,
            DispatchInterval = TimeSpan.Zero,
            HeartbeatInterval = TimeSpan.Zero,
            ReconnectDelay = TimeSpan.FromMilliseconds(1)
        });
        var service = new ControlPlaneAgentHostedService(
            journal,
            transport,
            new AllowControlPlaneAuthorizationPolicy(),
            new ControlPlaneCommandReceiptStore(options),
            new ControlPlaneJournalSignal(),
            services.GetRequiredService<IServiceScopeFactory>(),
            options,
            TimeProvider.System,
            NullLogger<ControlPlaneAgentHostedService>.Instance);

        try
        {
            await service.StartAsync(CancellationToken.None);
            await WaitUntilAsync(
                () => journal.ReadAttempts >= 2 && transport.CommandReadAttempts >= 3 && transport.Heartbeats > 0,
                TimeSpan.FromSeconds(5));
        }
        finally
        {
            await service.StopAsync(CancellationToken.None);
            service.Dispose();
            services.Dispose();
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }

    [Fact]
    public async Task HostedServiceAcknowledgesEventsOnlyAfterPrimaryAndReplicaAcceptThem()
    {
        var directory = Path.Combine(Path.GetTempPath(), "mule-control-plane-replicas", Guid.NewGuid().ToString());
        var identity = Identity();
        var envelope = new ControlPlaneEventEnvelope
        {
            EventId = Ulid.NewUlid(),
            Sequence = 1,
            Agent = identity,
            Kind = ControlPlaneEventKind.ActionCreated,
            PayloadType = ContractType.From("mule.action-created.v1"),
            OccurredOnUtc = DateTimeOffset.UtcNow
        };
        var journal = new PendingJournal(envelope);
        var primary = new RecordingTransport();
        var replica = new IncompleteOnceReplicaTransport();
        var services = new ServiceCollection().BuildServiceProvider();
        var options = Options.Create(new MuleControlPlaneAgentOptions
        {
            Identity = identity,
            JournalPath = Path.Combine(directory, "events.jsonl"),
            BatchSize = 10,
            ReconnectDelay = TimeSpan.FromMilliseconds(1)
        });
        var service = new ControlPlaneAgentHostedService(
            journal,
            primary,
            new AllowControlPlaneAuthorizationPolicy(),
            new ControlPlaneCommandReceiptStore(options),
            new ControlPlaneJournalSignal(),
            services.GetRequiredService<IServiceScopeFactory>(),
            options,
            TimeProvider.System,
            NullLogger<ControlPlaneAgentHostedService>.Instance,
            [replica]);

        try
        {
            await service.StartAsync(CancellationToken.None);
            await WaitUntilAsync(() => journal.Acknowledgements == 1, TimeSpan.FromSeconds(5));

            Assert.True(primary.EventDispatches >= 2);
            Assert.Equal(2, replica.EventDispatches);
            Assert.Equal(envelope.EventId, journal.AcknowledgedEventId);
        }
        finally
        {
            await service.StopAsync(CancellationToken.None);
            service.Dispose();
            services.Dispose();
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }

    [Fact]
    public async Task SignalsSupportPulseTimeoutAndCallerCancellation()
    {
        var journalSignal = new ControlPlaneJournalSignal();
        journalSignal.Pulse();
        journalSignal.Pulse();
        await journalSignal.WaitAsync(TimeSpan.FromHours(1), CancellationToken.None);
        await journalSignal.WaitAsync(TimeSpan.FromMilliseconds(1), CancellationToken.None);

        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            journalSignal.WaitAsync(TimeSpan.FromHours(1), cancelled.Token).AsTask());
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
        ServiceId = ServiceId.From("agent-resilience"),
        InstanceId = InstanceId.From("agent-resilience-1"),
        Environment = EnvironmentId.From("tests")
    };

    private sealed record TestPayload(string Value);

    private sealed class RecordingJournal : IControlPlaneJournal
    {
        public List<ControlPlaneEventEnvelope> Appended { get; } = [];

        public ValueTask<ControlPlaneEventEnvelope> AppendAsync(ControlPlaneEventEnvelope envelope, CancellationToken cancellationToken = default)
        {
            Appended.Add(envelope);
            return ValueTask.FromResult(envelope);
        }

        public ValueTask<IReadOnlyCollection<ControlPlaneEventEnvelope>> ReadPendingAsync(int batchSize, CancellationToken cancellationToken = default)
            => ValueTask.FromResult<IReadOnlyCollection<ControlPlaneEventEnvelope>>([]);

        public ValueTask AcknowledgeAsync(ControlPlaneEventAck acknowledgement, CancellationToken cancellationToken = default)
            => ValueTask.CompletedTask;

        public ValueTask<ControlPlaneJournalState> GetStateAsync(CancellationToken cancellationToken = default)
            => ValueTask.FromResult(new ControlPlaneJournalState(0, 0, null));
    }

    private sealed class ThrowOnceJournal : IControlPlaneJournal
    {
        public int ReadAttempts;

        public ValueTask<ControlPlaneEventEnvelope> AppendAsync(ControlPlaneEventEnvelope envelope, CancellationToken cancellationToken = default)
            => ValueTask.FromResult(envelope);

        public ValueTask<IReadOnlyCollection<ControlPlaneEventEnvelope>> ReadPendingAsync(int batchSize, CancellationToken cancellationToken = default)
        {
            if (Interlocked.Increment(ref ReadAttempts) == 1) throw new InvalidOperationException("transient journal failure");
            return ValueTask.FromResult<IReadOnlyCollection<ControlPlaneEventEnvelope>>([]);
        }

        public ValueTask AcknowledgeAsync(ControlPlaneEventAck acknowledgement, CancellationToken cancellationToken = default)
            => ValueTask.CompletedTask;

        public ValueTask<ControlPlaneJournalState> GetStateAsync(CancellationToken cancellationToken = default)
            => ValueTask.FromResult(new ControlPlaneJournalState(4, 0, null));
    }

    private sealed class ThrowOnceTransport : IControlPlaneTransport
    {
        public int CommandReadAttempts;
        public int Heartbeats;

        public ValueTask<ControlPlaneEventAck> SendEventsAsync(
            ControlPlaneAgentIdentity agent,
            IReadOnlyCollection<ControlPlaneEventEnvelope> events,
            CancellationToken cancellationToken = default)
            => ValueTask.FromResult(new ControlPlaneEventAck());

        public ValueTask SendHeartbeatAsync(ControlPlaneHeartbeat heartbeat, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref Heartbeats);
            return ValueTask.CompletedTask;
        }

        public async IAsyncEnumerable<ControlPlaneCommandEnvelope> ReadCommandsAsync(
            ControlPlaneAgentIdentity agent,
            [EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            var attempt = Interlocked.Increment(ref CommandReadAttempts);
            if (attempt == 1)
                throw new InvalidOperationException("transient command failure");
            if (attempt == 2)
                yield break;

            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            yield break;
        }

        public ValueTask SendCommandResultAsync(ControlPlaneCommandResult result, CancellationToken cancellationToken = default)
            => ValueTask.CompletedTask;
    }

    private sealed class PendingJournal(ControlPlaneEventEnvelope envelope) : IControlPlaneJournal
    {
        public int Acknowledgements;
        public Ulid AcknowledgedEventId { get; private set; }

        public ValueTask<ControlPlaneEventEnvelope> AppendAsync(
            ControlPlaneEventEnvelope value,
            CancellationToken cancellationToken = default)
            => ValueTask.FromResult(value);

        public ValueTask<IReadOnlyCollection<ControlPlaneEventEnvelope>> ReadPendingAsync(
            int batchSize,
            CancellationToken cancellationToken = default)
            => ValueTask.FromResult<IReadOnlyCollection<ControlPlaneEventEnvelope>>(
                Volatile.Read(ref Acknowledgements) == 0 ? [envelope] : []);

        public ValueTask AcknowledgeAsync(
            ControlPlaneEventAck acknowledgement,
            CancellationToken cancellationToken = default)
        {
            AcknowledgedEventId = Assert.Single(acknowledgement.AcceptedEventIds);
            Interlocked.Increment(ref Acknowledgements);
            return ValueTask.CompletedTask;
        }

        public ValueTask<ControlPlaneJournalState> GetStateAsync(CancellationToken cancellationToken = default)
            => ValueTask.FromResult(new ControlPlaneJournalState(0, Acknowledgements == 0 ? 1 : 0, envelope.OccurredOnUtc));
    }

    private class RecordingTransport : IControlPlaneTransport
    {
        public int EventDispatches;

        public virtual ValueTask<ControlPlaneEventAck> SendEventsAsync(
            ControlPlaneAgentIdentity agent,
            IReadOnlyCollection<ControlPlaneEventEnvelope> events,
            CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref EventDispatches);
            return ValueTask.FromResult(new ControlPlaneEventAck
            {
                AcceptedEventIds = events.Select(item => item.EventId).ToArray()
            });
        }

        public ValueTask SendHeartbeatAsync(ControlPlaneHeartbeat heartbeat, CancellationToken cancellationToken = default)
            => ValueTask.CompletedTask;

        public async IAsyncEnumerable<ControlPlaneCommandEnvelope> ReadCommandsAsync(
            ControlPlaneAgentIdentity agent,
            [EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            yield break;
        }

        public ValueTask SendCommandResultAsync(ControlPlaneCommandResult result, CancellationToken cancellationToken = default)
            => ValueTask.CompletedTask;
    }

    private sealed class IncompleteOnceReplicaTransport : RecordingTransport, IControlPlaneReplicaTransport
    {
        public override ValueTask<ControlPlaneEventAck> SendEventsAsync(
            ControlPlaneAgentIdentity agent,
            IReadOnlyCollection<ControlPlaneEventEnvelope> events,
            CancellationToken cancellationToken = default)
        {
            if (Interlocked.Increment(ref EventDispatches) == 1)
                return ValueTask.FromResult(new ControlPlaneEventAck());
            return ValueTask.FromResult(new ControlPlaneEventAck
            {
                AcceptedEventIds = events.Select(item => item.EventId).ToArray()
            });
        }
    }
}
