namespace Mule.ControlPlane.Tests;

using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Agent;

public sealed class ControlPlanePersistenceTests
{
    [Fact]
    public async Task FileJournalLoadsCheckpointsAndIgnoresBlankOrNullLines()
    {
        using var directory = new TemporaryDirectory();
        var path = Path.Combine(directory.Path, "journal.jsonl");
        var options = Options.Create(new MuleControlPlaneAgentOptions { JournalPath = path, Identity = Identity() });
        var journal = new FileControlPlaneJournal(options);
        var persisted = await journal.AppendAsync(Event(0));
        await File.AppendAllTextAsync(path, $"{Environment.NewLine}null{Environment.NewLine}");
        await File.WriteAllTextAsync(path + ".checkpoint", "invalid");

        var restarted = new FileControlPlaneJournal(options);
        Assert.Single(await restarted.ReadPendingAsync(0));
        Assert.Equal(persisted.OccurredOnUtc, (await restarted.GetStateAsync()).OldestPendingOnUtc);

        await restarted.AcknowledgeAsync(new ControlPlaneEventAck { ContiguousSequence = persisted.Sequence });
        await restarted.AcknowledgeAsync(new ControlPlaneEventAck { ContiguousSequence = persisted.Sequence });
        var afterCheckpoint = new FileControlPlaneJournal(options);
        var state = await afterCheckpoint.GetStateAsync();
        Assert.Equal(1, state.LastAcknowledgedSequence);
        Assert.Equal(0, state.PendingEntries);
        await Assert.ThrowsAsync<ArgumentNullException>(() => journal.AppendAsync(null).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => journal.AcknowledgeAsync(null).AsTask());
    }

    [Fact]
    public async Task FileJournalCompactsOneThousandAcknowledgedEntries()
    {
        using var directory = new TemporaryDirectory();
        var path = Path.Combine(directory.Path, "journal.jsonl");
        var options = Options.Create(new MuleControlPlaneAgentOptions { JournalPath = path, Identity = Identity() });
        var json = new JsonSerializerOptions(JsonSerializerDefaults.Web);
        json.Converters.Add(new JsonStringEnumConverter());
        var entries = Enumerable.Range(1, 1001)
            .Select(sequence => Event(sequence))
            .ToArray();
        await File.WriteAllLinesAsync(path, entries.Select(item => JsonSerializer.Serialize(item, json)));
        var journal = new FileControlPlaneJournal(options);

        Assert.Equal(1001, (await journal.ReadPendingAsync(2000)).Count);
        await journal.AcknowledgeAsync(new ControlPlaneEventAck { ContiguousSequence = 1000 });

        var remaining = Assert.Single(await journal.ReadPendingAsync(10));
        Assert.Equal(1001, remaining.Sequence);
        Assert.Single(await File.ReadAllLinesAsync(path));
    }

    [Fact]
    public async Task CommandReceiptsSurviveRestartAndIgnoreEmptyRecords()
    {
        using var directory = new TemporaryDirectory();
        var path = Path.Combine(directory.Path, "journal.jsonl");
        var options = Options.Create(new MuleControlPlaneAgentOptions { JournalPath = path, Identity = Identity() });
        var commandId = Ulid.NewUlid();
        var receipt = new ControlPlaneCommandResult
        {
            CommandId = commandId,
            Status = ControlPlaneCommandStatus.Completed,
            Agent = Identity(),
            OccurredOnUtc = DateTimeOffset.UtcNow
        };
        var store = new ControlPlaneCommandReceiptStore(options);

        Assert.Null(await store.FindAsync(commandId, default));
        await store.SaveAsync(receipt, default);
        await File.AppendAllTextAsync(path + ".commands", $"{Environment.NewLine}null{Environment.NewLine}");
        var restarted = new ControlPlaneCommandReceiptStore(options);

        var restored = await restarted.FindAsync(commandId, default);
        Assert.Equal(receipt.CommandId, restored.CommandId);
        Assert.Equal(receipt.Status, restored.Status);
        Assert.Equal(receipt.Agent.ServiceId, restored.Agent.ServiceId);
        Assert.Equal(receipt.Agent.InstanceId, restored.Agent.InstanceId);
        Assert.Equal(receipt.Agent.Environment, restored.Agent.Environment);
        Assert.Null(await restarted.FindAsync(Ulid.NewUlid(), default));
        _ = new ControlPlaneCommandReceiptStore(null);
        _ = new FileControlPlaneJournal(Options.Create(new MuleControlPlaneAgentOptions { JournalPath = " " }));
        Assert.Throws<ArgumentNullException>(() => new FileControlPlaneJournal(null));
    }

    [Fact]
    public void AgentBuilderExtensionsValidateAndReplaceAuthorization()
    {
        var services = new ServiceCollection();
        var builder = new ControlPlaneAgentBuilder(services);

        Assert.Same(builder, builder.AddCommandHandler<TestCommandHandler>());
        Assert.Same(builder, builder.UseCommandAuthorization<TestAuthorizationPolicy>());
        Assert.Contains(services, item => item.ServiceType == typeof(IControlPlaneCommandHandler));
        Assert.Contains(services, item => item.ServiceType == typeof(IControlPlaneAuthorizationPolicy));
        Assert.Throws<ArgumentNullException>(() => ControlPlaneAgentBuilderExtensions.AddCommandHandler<TestCommandHandler>(null));
        Assert.Throws<ArgumentNullException>(() => ControlPlaneAgentBuilderExtensions.UseCommandAuthorization<TestAuthorizationPolicy>(null));
    }

    private static ControlPlaneEventEnvelope Event(long sequence) => new()
    {
        EventId = Ulid.NewUlid(),
        Agent = Identity(),
        Sequence = sequence,
        Kind = ControlPlaneEventKind.ActionCreated,
        PayloadType = ContractType.From("mule.test.v1"),
        OccurredOnUtc = DateTimeOffset.UtcNow.AddSeconds(sequence),
        ActionId = Ulid.NewUlid(),
        ActionKey = ActionKey.From("test.action")
    };

    private static ControlPlaneAgentIdentity Identity() => new()
    {
        ServiceId = ServiceId.From("persistence"),
        Environment = EnvironmentId.From("test"),
        InstanceId = InstanceId.From("persistence-1")
    };

    private sealed class TemporaryDirectory : IDisposable
    {
        public TemporaryDirectory()
        {
            Path = System.IO.Path.Combine(System.IO.Path.GetTempPath(), "mule-control-plane-tests", Guid.NewGuid().ToString());
            Directory.CreateDirectory(Path);
        }

        public string Path { get; }

        public void Dispose() => Directory.Delete(Path, true);
    }

    private sealed class TestCommandHandler : IControlPlaneCommandHandler
    {
        public ControlPlaneCommandKind Kind => (ControlPlaneCommandKind)99;
        public ValueTask<ControlPlaneCommandExecutionResult> ExecuteAsync(ControlPlaneCommandEnvelope command, CancellationToken cancellationToken = default)
            => ValueTask.FromResult(ControlPlaneCommandExecutionResult.Completed());
    }

    private sealed class TestAuthorizationPolicy : IControlPlaneAuthorizationPolicy
    {
        public ValueTask<bool> CanExecuteAsync(ControlPlaneCommandEnvelope command, CancellationToken cancellationToken = default)
            => ValueTask.FromResult(true);
    }
}
