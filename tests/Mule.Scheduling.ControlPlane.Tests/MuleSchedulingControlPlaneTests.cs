namespace Mule.Scheduling.ControlPlane.Tests;

using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Mule.ControlPlane;
using Mule.ControlPlane.Agent;
using Mule.ControlPlane.Server;
using Mule.Scheduling.ControlPlane;

public sealed class MuleSchedulingControlPlaneTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 27, 20, 0, 0, TimeSpan.Zero);
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    [Fact]
    public async Task ObserverWritesTypedSchedulingEventsToTheAgentJournal()
    {
        var journal = new RecordingJournal();
        var services = new ServiceCollection();
        services.AddOptions<MuleControlPlaneAgentOptions>().Configure(options => options.Identity = Identity());
        services.AddSingleton<IControlPlaneJournal>(journal);
        new AgentBuilder(services).UseMuleScheduling();
        await using var provider = services.BuildServiceProvider();
        var observer = provider.GetRequiredService<IEnumerable<IMuleSchedulingObserver>>().Single();
        var schedule = Schedule();
        var occurrence = Occurrence(schedule.Id);

        await observer.OnEventAsync(new(MuleSchedulingEventKind.ScheduleChanged, Now, Schedule: schedule));
        await observer.OnEventAsync(new(MuleSchedulingEventKind.OccurrenceChanged, Now, Occurrence: occurrence));
        await observer.OnEventAsync(new(MuleSchedulingEventKind.ScheduleDeleted, Now, ScheduleName: schedule.Name));

        Assert.Collection(journal.Events,
            item => Assert.Equal(MuleSchedulingControlPlaneContracts.ScheduleChanged, item.PayloadType),
            item => Assert.Equal(MuleSchedulingControlPlaneContracts.OccurrenceChanged, item.PayloadType),
            item => Assert.Equal(MuleSchedulingControlPlaneContracts.ScheduleDeleted, item.PayloadType));
        Assert.All(journal.Events, item => Assert.Equal(ControlPlaneEventKind.Extension, item.Kind));
        Assert.Equal("billing", journal.Events[1].Lane);
    }

    [Fact]
    public async Task ProjectionReceivesEventsThroughTheNormalServerIngestionPath()
    {
        var store = new RecordingServerStore();
        var services = new ServiceCollection();
        services.AddSingleton<IControlPlaneServerStore>(store);
        services.AddMuleControlPlane(controlPlane => controlPlane.UseMuleScheduling());
        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var ingestion = scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>();
        var queries = scope.ServiceProvider.GetRequiredService<IMuleSchedulingControlPlaneQueryService>();
        var identity = Identity();
        var schedule = Schedule();
        var occurrence = Occurrence(schedule.Id);

        var ack = await ingestion.IngestAsync(identity,
        [
            Envelope(identity, 1, MuleSchedulingControlPlaneContracts.ScheduleChanged, SchedulePayload(schedule)),
            Envelope(identity, 2, MuleSchedulingControlPlaneContracts.OccurrenceChanged, OccurrencePayload(occurrence))
        ]);

        var schedules = await queries.GetSchedulesAsync(search: "invoice");
        var occurrences = await queries.GetOccurrencesAsync(Now.AddDays(-1), search: occurrence.CorrelationId);
        var dashboard = await queries.GetDashboardAsync(Now.AddDays(-1));
        Assert.Equal(2, ack.ContiguousSequence);
        Assert.Single(schedules);
        Assert.Single(occurrences);
        Assert.Equal(1, dashboard.ActiveSchedules);
        Assert.Equal(1, dashboard.PendingOccurrences);

        await ingestion.IngestAsync(identity,
        [
            Envelope(identity, 3, MuleSchedulingControlPlaneContracts.ScheduleDeleted,
                new MuleSchedulingScheduleCommand(schedule.Name.Value))
        ]);
        Assert.Empty(await queries.GetSchedulesAsync());

        await ingestion.IngestAsync(identity,
        [
            Envelope(identity, 1, MuleSchedulingControlPlaneContracts.ScheduleChanged, SchedulePayload(schedule))
        ]);
        Assert.Empty(await queries.GetSchedulesAsync());
    }

    [Fact]
    public async Task ExtensionHandlersMatchContractTypeAndExecuteOnlyTheirOperation()
    {
        var manager = new RecordingScheduleManager();
        var services = new ServiceCollection();
        services.AddOptions<MuleControlPlaneAgentOptions>().Configure(options => options.Identity = Identity());
        services.AddSingleton<IMuleScheduleManager>(manager);
        services.AddSingleton<IControlPlaneJournal, RecordingJournal>();
        new AgentBuilder(services).UseMuleScheduling();
        await using var provider = services.BuildServiceProvider();
        var handlers = provider.GetServices<IControlPlaneCommandHandler>().ToArray();
        var pause = Command(MuleSchedulingControlPlaneContracts.PauseSchedule, "invoice.hourly");
        var handler = Assert.Single(handlers.Where(x => x.CanHandle(pause)));

        var result = await handler.ExecuteAsync(pause);

        Assert.Equal(ControlPlaneCommandStatus.Completed, result.Status);
        Assert.Equal(["pause:invoice.hourly"], manager.Operations);
        Assert.DoesNotContain(handlers, x => x.CommandType != MuleSchedulingControlPlaneContracts.PauseSchedule && x.CanHandle(pause));
    }

    [Fact]
    public async Task CommandsRejectInvalidPayloadAndReportMissingDelete()
    {
        var manager = new RecordingScheduleManager { DeleteResult = false };
        var services = new ServiceCollection();
        services.AddOptions<MuleControlPlaneAgentOptions>().Configure(options => options.Identity = Identity());
        services.AddSingleton<IMuleScheduleManager>(manager);
        services.AddSingleton<IControlPlaneJournal, RecordingJournal>();
        new AgentBuilder(services).UseMuleScheduling();
        await using var provider = services.BuildServiceProvider();
        var handlers = provider.GetServices<IControlPlaneCommandHandler>().ToArray();
        var pause = handlers.Single(x => x.CommandType == MuleSchedulingControlPlaneContracts.PauseSchedule);
        var delete = handlers.Single(x => x.CommandType == MuleSchedulingControlPlaneContracts.DeleteSchedule);

        var invalid = await pause.ExecuteAsync(Command(MuleSchedulingControlPlaneContracts.PauseSchedule, "") with { Payload = [] });
        var missing = await delete.ExecuteAsync(Command(MuleSchedulingControlPlaneContracts.DeleteSchedule, "missing"));

        Assert.Equal("invalid_schedule", invalid.ErrorCode);
        Assert.Equal("schedule_not_found", missing.ErrorCode);
    }

    [Fact]
    public void RegistrationAddsSchedulingCapabilityAndServerModule()
    {
        var services = new ServiceCollection();
        services.AddOptions<MuleControlPlaneAgentOptions>().Configure(options => options.Identity = Identity());
        new AgentBuilder(services).UseMuleScheduling();
        services.AddMuleControlPlane(controlPlane => controlPlane.UseMuleScheduling());
        using var provider = services.BuildServiceProvider();

        var options = provider.GetRequiredService<IOptions<MuleControlPlaneAgentOptions>>().Value;
        var module = Assert.Single(provider.GetServices<IControlPlaneModule>());
        Assert.Contains(MuleSchedulingControlPlaneContracts.Capability, options.Identity.Capabilities);
        Assert.Contains(MuleSchedulingControlPlaneContracts.ScheduleChanged, module.EventTypes);
        Assert.Contains(ControlPlaneCommandKind.Extension, module.CommandKinds);
    }

    private static ControlPlaneCommandEnvelope Command(ContractType type, string name) => new()
    {
        CommandId = Ulid.NewUlid(),
        Kind = ControlPlaneCommandKind.Extension,
        ServiceId = ServiceId.From("orders"),
        Environment = EnvironmentId.From("test"),
        PayloadType = type,
        Payload = JsonSerializer.SerializeToUtf8Bytes(new MuleSchedulingScheduleCommand(name), Json),
        CreatedOnUtc = Now,
        DispatchToken = Ulid.NewUlid()
    };

    private static ControlPlaneEventEnvelope Envelope(ControlPlaneAgentIdentity identity, long sequence, ContractType type, object payload) => new()
    {
        EventId = Ulid.NewUlid(),
        Agent = identity,
        Sequence = sequence,
        Kind = ControlPlaneEventKind.Extension,
        PayloadType = type,
        Payload = JsonSerializer.SerializeToUtf8Bytes(payload, Json),
        OccurredOnUtc = Now
    };

    private static MuleSchedulingSchedulePayload SchedulePayload(MuleSchedule value) => new(
        value.Id.ToString(), value.Name.Value, value.TaskKey.Value, value.Cron, value.CronFormat, value.TimeZone,
        value.Lane, value.Misfire, value.Overlap, value.Status, value.Revision, value.Occurrences,
        value.NextOccurrenceOnUtc, value.CreatedOnUtc, value.UpdatedOnUtc);

    private static MuleSchedulingOccurrencePayload OccurrencePayload(MuleTaskOccurrence value) => new(
        value.Id.ToString(), value.ScheduleId?.ToString(), value.Name.Value, value.TaskKey.Value, value.Source,
        value.Status, value.ScheduledOnUtc, value.NotBeforeUtc, value.Lane, value.CorrelationId,
        value.ActionId?.ToString(), value.MaterializationAttempts, value.LastError, value.CreatedOnUtc,
        value.UpdatedOnUtc, value.CompletedOnUtc);

    private static MuleSchedule Schedule() => new()
    {
        Id = Ulid.NewUlid(),
        Name = MuleTaskName.From("invoice.hourly"),
        TaskKey = MuleTaskKey.From("billing.invoice.v1"),
        Cron = "0 * * * *",
        Lane = "billing",
        Status = MuleScheduleStatus.Active,
        NextOccurrenceOnUtc = Now.AddHours(1),
        CreatedOnUtc = Now,
        UpdatedOnUtc = Now
    };

    private static MuleTaskOccurrence Occurrence(Ulid scheduleId) => new()
    {
        Id = Ulid.NewUlid(),
        ScheduleId = scheduleId,
        Name = MuleTaskName.From("invoice.hourly:202611272000"),
        TaskKey = MuleTaskKey.From("billing.invoice.v1"),
        Source = MuleTaskOccurrenceSource.Schedule,
        Status = MuleTaskOccurrenceStatus.Pending,
        ScheduledOnUtc = Now,
        NotBeforeUtc = Now,
        Lane = "billing",
        CorrelationId = "trace-invoice-1",
        CreatedOnUtc = Now,
        UpdatedOnUtc = Now
    };

    private static ControlPlaneAgentIdentity Identity() => new()
    {
        ServiceId = ServiceId.From("orders"),
        Environment = EnvironmentId.From("test"),
        InstanceId = InstanceId.From("orders-1"),
        ApplicationVersion = "1.0.0"
    };

    private sealed class AgentBuilder(IServiceCollection services) : IControlPlaneAgentBuilder
    {
        public IServiceCollection Services { get; } = services;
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
        public ValueTask AcknowledgeAsync(ControlPlaneEventAck acknowledgement, CancellationToken cancellationToken = default) => ValueTask.CompletedTask;
        public ValueTask<ControlPlaneJournalState> GetStateAsync(CancellationToken cancellationToken = default)
            => ValueTask.FromResult(new ControlPlaneJournalState(0, Events.Count, Events.FirstOrDefault()?.OccurredOnUtc));
    }

    private sealed class RecordingServerStore : IControlPlaneServerStore
    {
        public ValueTask<ControlPlaneEventAck> IngestAsync(ControlPlaneAgentIdentity agent, IReadOnlyCollection<ControlPlaneEventEnvelope> events, CancellationToken cancellationToken = default)
            => ValueTask.FromResult(new ControlPlaneEventAck
            {
                ContiguousSequence = events.Max(x => x.Sequence),
                AcceptedEventIds = events.Select(x => x.EventId).ToArray()
            });
        public ValueTask RecordHeartbeatAsync(ControlPlaneHeartbeat heartbeat, CancellationToken cancellationToken = default) => ValueTask.CompletedTask;
        public ValueTask<ControlPlaneCommandEnvelope> AddCommandAsync(ControlPlaneCommandEnvelope command, CancellationToken cancellationToken = default) => ValueTask.FromResult(command);
        public ValueTask<IReadOnlyCollection<ControlPlaneCommandEnvelope>> ClaimCommandsAsync(ControlPlaneAgentIdentity agent, int batchSize, DateTimeOffset now, CancellationToken cancellationToken = default)
            => ValueTask.FromResult<IReadOnlyCollection<ControlPlaneCommandEnvelope>>([]);
        public ValueTask RecordCommandResultAsync(ControlPlaneCommandResult result, CancellationToken cancellationToken = default) => ValueTask.CompletedTask;
        public ValueTask<ControlPlaneCommandResult> GetCommandResultAsync(Ulid commandId, CancellationToken cancellationToken = default)
            => ValueTask.FromResult<ControlPlaneCommandResult>(null);
    }

    private sealed class RecordingScheduleManager : IMuleScheduleManager
    {
        public List<string> Operations { get; } = [];
        public bool DeleteResult { get; set; } = true;
        public ValueTask<MuleSchedule> PauseAsync(MuleTaskName name, CancellationToken cancellationToken = default)
        {
            Operations.Add($"pause:{name.Value}");
            return ValueTask.FromResult(WithState(MuleScheduleStatus.Paused));
        }
        public ValueTask<MuleSchedule> ResumeAsync(MuleTaskName name, CancellationToken cancellationToken = default)
        {
            Operations.Add($"resume:{name.Value}");
            return ValueTask.FromResult(Schedule());
        }
        public ValueTask<MuleTaskReceipt> TriggerAsync(MuleTaskName name, CancellationToken cancellationToken = default)
        {
            Operations.Add($"trigger:{name.Value}");
            return ValueTask.FromResult(new MuleTaskReceipt(Ulid.NewUlid(), null, name));
        }
        public ValueTask<bool> DeleteAsync(MuleTaskName name, CancellationToken cancellationToken = default)
        {
            Operations.Add($"delete:{name.Value}");
            return ValueTask.FromResult(DeleteResult);
        }

        private static MuleSchedule WithState(MuleScheduleStatus status)
        {
            var schedule = Schedule();
            schedule.Status = status;
            return schedule;
        }
    }
}
