namespace Mule.ControlPlane.Tests;

using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Mule.ControlPlane.Server;
using Mule.ControlPlane.Storage.EntityFrameworkCore;

public sealed class ControlPlaneServerTests
{
    [Fact]
    public async Task IngestionIsIdempotentAndBuildsActionProjection()
    {
        await using var provider = CreateProvider();
        var identity = Identity();
        var actionId = Ulid.NewUlid();
        var created = Event(identity, actionId, 1, ControlPlaneEventKind.ActionCreated);
        var completed = Event(identity, actionId, 2, ControlPlaneEventKind.ActionCompleted);

        await using (var scope = provider.CreateAsyncScope())
        {
            var ingestion = scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>();
            var first = await ingestion.IngestAsync(identity, [created, completed]);
            var duplicate = await ingestion.IngestAsync(identity, [created, completed]);
            Assert.Equal(2, first.ContiguousSequence);
            Assert.Equal(2, duplicate.AcceptedEventIds.Count);
        }

        await using (var scope = provider.CreateAsyncScope())
        {
            var query = scope.ServiceProvider.GetRequiredService<IControlPlaneQueryService>();
            var action = await query.GetActionAsync(actionId);
            var events = await query.GetActionEventsAsync(actionId);
            var dashboard = await query.GetDashboardAsync(identity.ServiceId, identity.Environment);
            Assert.Equal(DurableActionStatus.Completed, action.Status);
            Assert.Equal(2, events.Count);
            Assert.Equal(1, dashboard.Completed);
            Assert.Single(dashboard.Activity);
        }
    }

    [Fact]
    public async Task IngestionRejectsInvalidContractsWithoutPersistingThem()
    {
        await using var provider = CreateProvider();
        var identity = Identity();
        var invalid = Event(identity, Ulid.NewUlid(), 1, ControlPlaneEventKind.ActionCreated) with { ContractVersion = 99 };

        await using var scope = provider.CreateAsyncScope();
        var ingestion = scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>();
        var result = await ingestion.IngestAsync(identity, [invalid]);
        var query = scope.ServiceProvider.GetRequiredService<IControlPlaneQueryService>();
        var page = await query.GetActionsAsync(new ControlPlaneActionQuery());

        Assert.Contains(invalid.EventId, result.RejectedEventIds);
        Assert.Empty(page.Items);
    }

    [Fact]
    public async Task CommandsArePersistedTargetedAndCompleted()
    {
        await using var provider = CreateProvider();
        var identity = Identity();
        var command = new ControlPlaneCommandEnvelope
        {
            CommandId = Ulid.NewUlid(),
            Kind = ControlPlaneCommandKind.CancelAction,
            ServiceId = identity.ServiceId,
            Environment = identity.Environment,
            TargetInstanceId = identity.InstanceId,
            PayloadType = ContractType.From("mule.cancel-action.v1"),
            CreatedOnUtc = DateTimeOffset.UtcNow,
            RequestedBy = "operator"
        };

        await using (var scope = provider.CreateAsyncScope())
        {
            await scope.ServiceProvider.GetRequiredService<IControlPlaneCommandService>().ScheduleAsync(command);
            var store = scope.ServiceProvider.GetRequiredService<IControlPlaneServerStore>();
            var claimed = await store.ClaimCommandsAsync(identity, 10, DateTimeOffset.UtcNow);
            Assert.Single(claimed);
            await store.RecordCommandResultAsync(new ControlPlaneCommandResult
            {
                CommandId = command.CommandId,
                Agent = identity,
                Status = ControlPlaneCommandStatus.Completed,
                OccurredOnUtc = DateTimeOffset.UtcNow,
                Message = "cancelled",
                DispatchToken = claimed.Single().DispatchToken
            });
        }

        await using (var scope = provider.CreateAsyncScope())
        {
            var result = await scope.ServiceProvider.GetRequiredService<IControlPlaneCommandService>().GetResultAsync(command.CommandId);
            Assert.Equal(ControlPlaneCommandStatus.Completed, result.Status);
            Assert.Equal("cancelled", result.Message);
        }
    }

    [Fact]
    public async Task HeartbeatMakesAgentVisibleOnDashboard()
    {
        await using var provider = CreateProvider();
        var identity = Identity();
        await using var scope = provider.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>().RecordHeartbeatAsync(new ControlPlaneHeartbeat
        {
            Agent = identity,
            SentOnUtc = DateTimeOffset.UtcNow
        });

        var dashboard = await scope.ServiceProvider.GetRequiredService<IControlPlaneQueryService>()
            .GetDashboardAsync(identity.ServiceId, identity.Environment);
        Assert.Equal(1, dashboard.ConnectedInstances);
    }

    [Fact]
    public async Task PayloadSanitizerRejectsOversizedPayload()
    {
        await using var provider = CreateProvider();
        var identity = Identity();
        var value = Event(identity, Ulid.NewUlid(), 1, ControlPlaneEventKind.ActionCreated) with
        {
            Payload = new byte[1024 * 1024 + 1]
        };

        await using var scope = provider.CreateAsyncScope();
        var ingestion = scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>();
        await Assert.ThrowsAsync<InvalidOperationException>(() => ingestion.IngestAsync(identity, [value]).AsTask());
    }

    [Fact]
    public async Task CommandLeaseCanBeRecoveredAndRejectsAStaleResult()
    {
        await using var provider = CreateProvider(options => options.CommandLeaseDuration = TimeSpan.FromSeconds(1));
        var firstAgent = Identity();
        var secondAgent = firstAgent with { InstanceId = InstanceId.From("billing-2") };
        var command = new ControlPlaneCommandEnvelope
        {
            CommandId = Ulid.NewUlid(),
            Kind = ControlPlaneCommandKind.CancelAction,
            ServiceId = firstAgent.ServiceId,
            Environment = firstAgent.Environment,
            PayloadType = ContractType.From("mule.cancel-action.v1"),
            CreatedOnUtc = DateTimeOffset.UtcNow
        };
        var now = DateTimeOffset.UtcNow;

        await using (var scope = provider.CreateAsyncScope())
            await scope.ServiceProvider.GetRequiredService<IControlPlaneCommandService>().ScheduleAsync(command);

        ControlPlaneCommandEnvelope first;
        await using (var scope = provider.CreateAsyncScope())
            first = Assert.Single(await scope.ServiceProvider.GetRequiredService<IControlPlaneServerStore>()
                .ClaimCommandsAsync(firstAgent, 1, now));

        await using (var scope = provider.CreateAsyncScope())
            Assert.Empty(await scope.ServiceProvider.GetRequiredService<IControlPlaneServerStore>()
                .ClaimCommandsAsync(secondAgent, 1, now.AddMilliseconds(500)));

        ControlPlaneCommandEnvelope recovered;
        await using (var scope = provider.CreateAsyncScope())
            recovered = Assert.Single(await scope.ServiceProvider.GetRequiredService<IControlPlaneServerStore>()
                .ClaimCommandsAsync(secondAgent, 1, now.AddSeconds(2)));
        Assert.NotEqual(first.DispatchToken, recovered.DispatchToken);

        await using (var scope = provider.CreateAsyncScope())
        {
            var store = scope.ServiceProvider.GetRequiredService<IControlPlaneServerStore>();
            await store.RecordCommandResultAsync(Result(command.CommandId, firstAgent, first.DispatchToken));
            Assert.Null(await store.GetCommandResultAsync(command.CommandId));
            await store.RecordCommandResultAsync(Result(command.CommandId, secondAgent, recovered.DispatchToken));
            Assert.Equal(ControlPlaneCommandStatus.Completed, (await store.GetCommandResultAsync(command.CommandId)).Status);
        }
    }

    private static ServiceProvider CreateProvider(Action<MuleControlPlaneServerOptions> configure = null)
    {
        var services = new ServiceCollection();
        var databaseName = Guid.NewGuid().ToString();
        services.AddLogging();
        services.AddMuleControlPlane(controlPlane =>
        {
            if (configure != null) controlPlane.Configure(configure);
            controlPlane.UseEntityFrameworkCore(options => options.UseInMemoryDatabase(databaseName));
        });
        var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        scope.ServiceProvider.GetRequiredService<ControlPlaneDbContext>().Database.EnsureCreated();
        return provider;
    }

    private static ControlPlaneCommandResult Result(Ulid commandId, ControlPlaneAgentIdentity agent, Ulid dispatchToken) => new()
    {
        CommandId = commandId,
        Agent = agent,
        Status = ControlPlaneCommandStatus.Completed,
        OccurredOnUtc = DateTimeOffset.UtcNow,
        DispatchToken = dispatchToken
    };

    private static ControlPlaneAgentIdentity Identity() => new()
    {
        ServiceId = ServiceId.From("billing"),
        InstanceId = InstanceId.From("billing-1"),
        Environment = EnvironmentId.From("integration"),
        ApplicationVersion = "2.3.2"
    };

    private static ControlPlaneEventEnvelope Event(
        ControlPlaneAgentIdentity identity,
        Ulid actionId,
        long sequence,
        ControlPlaneEventKind kind) => new()
        {
            EventId = Ulid.NewUlid(),
            Agent = identity,
            Sequence = sequence,
            Kind = kind,
            PayloadType = ContractType.From($"mule.{kind.ToString().ToLowerInvariant()}.v1"),
            OccurredOnUtc = DateTimeOffset.UtcNow,
            ActionId = actionId,
            ActionKey = ActionKey.From("billing.capture"),
            Lane = "payments"
        };
}
