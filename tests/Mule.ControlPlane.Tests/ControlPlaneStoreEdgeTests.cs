namespace Mule.ControlPlane.Tests;

using System.Diagnostics;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Server;
using Mule.ControlPlane.Storage.EntityFrameworkCore;

public sealed class ControlPlaneStoreEdgeTests
{
    [Fact]
    public async Task ProjectionTracksRetriesFailuresCancellationAndActivity()
    {
        await using var provider = CreateProvider();
        var identity = Identity();
        var retryId = Ulid.NewUlid();
        var failedId = Ulid.NewUlid();
        var cancelledId = Ulid.NewUlid();
        var replayId = Ulid.NewUlid();
        var now = DateTimeOffset.UtcNow;
        var next = now.AddMinutes(2);
        var events = new[]
        {
            Event(identity, retryId, 1, ControlPlaneEventKind.ActionCreated, now, correlationId: "invoice-42"),
            Event(identity, retryId, 2, ControlPlaneEventKind.ExecutionStarted, now.AddSeconds(1)),
            Event(identity, retryId, 3, ControlPlaneEventKind.AttemptStarted, now.AddSeconds(2)),
            Event(identity, retryId, 4, ControlPlaneEventKind.AttemptFailed, now.AddSeconds(3), JsonSerializer.SerializeToUtf8Bytes(new { error = "temporary", nextAttemptOnUtc = next })),
            Event(identity, retryId, 5, ControlPlaneEventKind.RetryScheduled, now.AddSeconds(4), JsonSerializer.SerializeToUtf8Bytes(new { nextAttemptOnUtc = next })),
            Event(identity, retryId, 6, ControlPlaneEventKind.ActionCompleted, now.AddSeconds(5)),
            Event(identity, failedId, 7, ControlPlaneEventKind.ActionCreated, now.AddSeconds(6), actionKey: default, lane: null),
            Event(identity, failedId, 8, ControlPlaneEventKind.RetriesExhausted, now.AddSeconds(7), "not-json"u8.ToArray()),
            Event(identity, failedId, 9, ControlPlaneEventKind.ReplayFailed, now.AddSeconds(8), JsonSerializer.SerializeToUtf8Bytes(new { error = "terminal" })),
            Event(identity, cancelledId, 10, ControlPlaneEventKind.ActionCreated, now.AddSeconds(9)),
            Event(identity, cancelledId, 11, ControlPlaneEventKind.ActionCancelled, now.AddSeconds(10)),
            Event(identity, replayId, 12, ControlPlaneEventKind.ReplayCompleted, now.AddSeconds(11)),
            Event(identity, Ulid.Empty, 13, ControlPlaneEventKind.AttemptStarted, now.AddSeconds(12))
        };

        await using (var scope = provider.CreateAsyncScope())
            await scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>().IngestAsync(identity, events);

        await using var queryScope = provider.CreateAsyncScope();
        var queries = queryScope.ServiceProvider.GetRequiredService<IControlPlaneQueryService>();
        var retry = await queries.GetActionAsync(retryId);
        var failed = await queries.GetActionAsync(failedId);
        var cancelled = await queries.GetActionAsync(cancelledId);
        var replay = await queries.GetActionAsync(replayId);
        var dashboard = await queries.GetDashboardAsync(identity.ServiceId, identity.Environment);
        var byFailure = await queries.GetActionsAsync(new ControlPlaneActionQuery(Search: "terminal"));

        Assert.Equal(DurableActionStatus.Completed, retry.Status);
        Assert.Equal(1, retry.Attempts);
        Assert.Null(retry.LastError);
        Assert.Null(retry.NextAttemptOnUtc);
        Assert.Equal("terminal", failed.LastError);
        Assert.Equal(DurableActionStatus.Failed, failed.Status);
        Assert.Equal(DurableActionStatus.Cancelled, cancelled.Status);
        Assert.Equal(DurableActionStatus.Completed, replay.Status);
        Assert.Equal(2, dashboard.Completed);
        Assert.Equal(1, dashboard.Failed);
        Assert.Equal(1, dashboard.Cancelled);
        Assert.Equal(3, dashboard.Activity.Sum(point => point.Created));
        Assert.Equal(2, dashboard.Activity.Sum(point => point.Completed));
        Assert.Equal(2, dashboard.Activity.Sum(point => point.Failed));
        Assert.Equal(failedId, Assert.Single(byFailure.Items).ActionId);
    }

    [Fact]
    public async Task ActionQueriesApplyEveryFilterAndNormalizePaging()
    {
        await using var provider = CreateProvider();
        var identity = Identity();
        var actionId = Ulid.NewUlid();
        var traceContext = new ActivityContext(
            ActivityTraceId.CreateRandom(),
            ActivitySpanId.CreateRandom(),
            ActivityTraceFlags.Recorded);
        var traceParent = $"00-{traceContext.TraceId}-{traceContext.SpanId}-01";
        await IngestAsync(provider, Event(identity, actionId, 1, ControlPlaneEventKind.ActionCreated,
            DateTimeOffset.UtcNow,
            correlationId: "correlation-77",
            actionKey: ActionKey.From("payments.capture"),
            lane: "priority",
            metadata: new Dictionary<string, string>
            {
                ["traceparent"] = traceParent,
                [MuleMetadata.Tenant] = "tenant:north",
                [MuleMetadata.Resource] = "resource:invoice-api"
            }));

        await using var scope = provider.CreateAsyncScope();
        var queries = scope.ServiceProvider.GetRequiredService<IControlPlaneQueryService>();
        foreach (var query in new[]
        {
            new ControlPlaneActionQuery(ServiceId: identity.ServiceId),
            new ControlPlaneActionQuery(Environment: identity.Environment),
            new ControlPlaneActionQuery(Status: DurableActionStatus.Pending),
            new ControlPlaneActionQuery(Lane: "priority"),
            new ControlPlaneActionQuery(ActionKey: "payments.capture"),
            new ControlPlaneActionQuery(Search: "billing"),
            new ControlPlaneActionQuery(Search: "billing-1"),
            new ControlPlaneActionQuery(Search: traceContext.TraceId.ToHexString()),
            new ControlPlaneActionQuery(Search: "correlation-77"),
            new ControlPlaneActionQuery(Search: "tenant:north"),
            new ControlPlaneActionQuery(Search: "resource:invoice-api"),
            new ControlPlaneActionQuery { Tenant = TenantKey.From("tenant:north") },
            new ControlPlaneActionQuery { Resource = ResourceKey.From("resource:invoice-api") },
            new ControlPlaneActionQuery(Search: actionId.ToString()),
            new ControlPlaneActionQuery(Page: -10, PageSize: 500, Descending: false)
        })
            Assert.Single((await queries.GetActionsAsync(query)).Items);

        Assert.Empty((await queries.GetActionsAsync(new ControlPlaneActionQuery(Search: "missing"))).Items);
        Assert.Empty((await queries.GetActionsAsync(new ControlPlaneActionQuery(Search: Ulid.NewUlid().ToString()))).Items);
        var normalized = await queries.GetActionsAsync(new ControlPlaneActionQuery(Page: 0, PageSize: 0));
        Assert.Equal(1, normalized.Page);
        Assert.Equal(1, normalized.PageSize);
        var item = Assert.Single(normalized.Items);
        Assert.Equal(traceContext.TraceId.ToHexString(), item.TraceId);
        Assert.Equal(identity.InstanceId, item.InstanceId);
        Assert.Equal(TenantKey.From("tenant:north"), item.Tenant);
        Assert.Equal(ResourceKey.From("resource:invoice-api"), item.Resource);
        Assert.Null(await queries.GetActionAsync(Ulid.NewUlid()));
        await Assert.ThrowsAsync<ArgumentNullException>(() => queries.GetActionsAsync(null).AsTask());
    }

    [Fact]
    public async Task ReplayLineageProjectsAndSearchesBothSides()
    {
        await using var provider = CreateProvider();
        var identity = Identity();
        var sourceId = Ulid.NewUlid();
        var replayId = Ulid.NewUlid();
        var now = DateTimeOffset.UtcNow;
        const string traceId = "4bf92f3577b34da6a3ce929d0e0e4736";
        const string traceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        await IngestAsync(provider,
            Event(identity, sourceId, 1, ControlPlaneEventKind.ActionCreated, now,
                correlationId: "invoice-42", actionKey: ActionKey.From("billing.capture"),
                metadata: new Dictionary<string, string> { ["traceparent"] = traceParent }),
            Event(identity, sourceId, 2, ControlPlaneEventKind.RetriesExhausted, now.AddSeconds(1),
                JsonSerializer.SerializeToUtf8Bytes(new { Error = "declined" }),
                correlationId: "invoice-42", actionKey: ActionKey.From("billing.capture")),
            Event(identity, sourceId, 3, ControlPlaneEventKind.ReplayAccepted, now.AddSeconds(2),
                JsonSerializer.SerializeToUtf8Bytes(new
                {
                    ReplayActionId = replayId,
                    ReplayRootActionId = sourceId,
                    ReplaySequence = 1
                }), correlationId: "invoice-42", actionKey: ActionKey.From("billing.capture")),
            Event(identity, replayId, 4, ControlPlaneEventKind.ActionCreated, now.AddSeconds(3),
                correlationId: "invoice-42", actionKey: ActionKey.From("billing.capture"),
                metadata: new Dictionary<string, string>
                {
                    ["traceparent"] = traceParent,
                    [MuleReplayMetadata.SourceActionId] = sourceId.ToString(),
                    [MuleReplayMetadata.RootActionId] = sourceId.ToString(),
                    [MuleReplayMetadata.Sequence] = "1"
                }));

        await using var scope = provider.CreateAsyncScope();
        var queries = scope.ServiceProvider.GetRequiredService<IControlPlaneQueryService>();
        var source = await queries.GetActionAsync(sourceId);
        var replay = await queries.GetActionAsync(replayId);
        var bySource = await queries.GetActionsAsync(new ControlPlaneActionQuery(Search: sourceId.ToString()));
        var byReplay = await queries.GetActionsAsync(new ControlPlaneActionQuery(Search: replayId.ToString()));
        var replayed = await queries.GetActionsAsync(new ControlPlaneActionQuery(OperationalStatus: ControlPlaneActionStatus.Replayed));
        var activeFailures = await queries.GetActionsAsync(new ControlPlaneActionQuery(OperationalStatus: ControlPlaneActionStatus.Failed));
        var pending = await queries.GetActionsAsync(new ControlPlaneActionQuery(OperationalStatus: ControlPlaneActionStatus.Pending));
        var auditFailures = await queries.GetActionsAsync(new ControlPlaneActionQuery(Status: DurableActionStatus.Failed));
        var dashboard = await queries.GetDashboardAsync(identity.ServiceId, identity.Environment);

        Assert.Equal(replayId, source.ReplayActionId);
        Assert.Equal(sourceId, source.ReplayRootActionId);
        Assert.Equal(DurableActionStatus.Failed, source.Status);
        Assert.Equal(ControlPlaneActionStatus.Replayed, source.OperationalStatus);
        Assert.Equal(sourceId, replay.ReplayOfActionId);
        Assert.Equal(sourceId, replay.ReplayRootActionId);
        Assert.Equal(1, replay.ReplaySequence);
        Assert.Equal(traceId, replay.TraceId);
        Assert.Equal(2, bySource.TotalCount);
        Assert.Equal(2, byReplay.TotalCount);
        Assert.Equal(sourceId, Assert.Single(replayed.Items).ActionId);
        Assert.Empty(activeFailures.Items);
        Assert.Equal(replayId, Assert.Single(pending.Items).ActionId);
        Assert.Equal(sourceId, Assert.Single(auditFailures.Items).ActionId);
        Assert.Equal(0, dashboard.Failed);
        Assert.Empty(dashboard.FailuresByActionKey);
    }

    [Fact]
    public async Task ReplayProjectionToleratesMissingLineageAndUnknownRelatedAction()
    {
        await using var provider = CreateProvider();
        var identity = Identity();
        var sourceId = Ulid.NewUlid();
        var unknownReplayId = Ulid.NewUlid();
        var now = DateTimeOffset.UtcNow;

        await IngestAsync(provider,
            Event(identity, sourceId, 1, ControlPlaneEventKind.ActionCreated, now),
            Event(identity, sourceId, 2, ControlPlaneEventKind.ReplayAccepted, now.AddSeconds(1),
                JsonSerializer.SerializeToUtf8Bytes(new { ReplayActionId = unknownReplayId })),
            Event(identity, sourceId, 3, ControlPlaneEventKind.ReplayAccepted, now.AddSeconds(2),
                "{}"u8.ToArray()));

        await using var scope = provider.CreateAsyncScope();
        var source = await scope.ServiceProvider.GetRequiredService<IControlPlaneQueryService>()
            .GetActionAsync(sourceId);

        Assert.Equal(unknownReplayId, source.ReplayActionId);
        Assert.Equal(sourceId, source.ReplayRootActionId);
    }

    [Fact]
    public async Task ReplayProjection_Links_Related_Action_When_Events_Arrive_Out_Of_Order()
    {
        await using var provider = CreateProvider();
        var identity = Identity();
        var sourceId = Ulid.NewUlid();
        var replayId = Ulid.NewUlid();
        var now = DateTimeOffset.UtcNow;

        await IngestAsync(provider,
            Event(identity, replayId, 1, ControlPlaneEventKind.ActionCreated, now),
            Event(identity, sourceId, 2, ControlPlaneEventKind.ActionCreated, now.AddSeconds(1)),
            Event(identity, sourceId, 3, ControlPlaneEventKind.ReplayAccepted, now.AddSeconds(2),
                JsonSerializer.SerializeToUtf8Bytes(new
                {
                    ReplayActionId = replayId,
                    ReplayRootActionId = sourceId,
                    ReplaySequence = 2
                })));

        await using var scope = provider.CreateAsyncScope();
        var replay = await scope.ServiceProvider.GetRequiredService<IControlPlaneQueryService>()
            .GetActionAsync(replayId);

        Assert.Equal(sourceId, replay.ReplayOfActionId);
        Assert.Equal(sourceId, replay.ReplayRootActionId);
        Assert.Equal(2, replay.ReplaySequence);
    }

    [Fact]
    public async Task CommandSummariesProjectRelatedActionTelemetryFromTheirPayload()
    {
        await using var provider = CreateProvider();
        var identity = Identity();
        var actionId = Ulid.NewUlid();
        var now = DateTimeOffset.UtcNow;
        await IngestAsync(provider, Event(identity, actionId, 1, ControlPlaneEventKind.ActionCreated, now,
            correlationId: "invoice-42", actionKey: ActionKey.From("billing.capture"),
            metadata: new Dictionary<string, string>
            {
                ["traceparent"] = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
            }));
        var command = Command(identity, now) with
        {
            Kind = ControlPlaneCommandKind.ReplayAction,
            PayloadType = ContractType.From("mule.replay-action.v1"),
            Payload = JsonSerializer.SerializeToUtf8Bytes(new ReplayActionCommand(
                actionId, Ulid.NewUlid(), "operator", "retry"))
        };

        await using var scope = provider.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<IControlPlaneCommandService>().ScheduleAsync(command);
        var summary = Assert.Single(await scope.ServiceProvider.GetRequiredService<IControlPlaneQueryService>().GetCommandsAsync());

        Assert.Equal(actionId, summary.RelatedActionId);
        Assert.Equal("4bf92f3577b34da6a3ce929d0e0e4736", summary.TraceId);
        Assert.Equal("invoice-42", summary.CorrelationId);
    }

    [Fact]
    public async Task HeartbeatsUpdateAgentsAndDashboardFilters()
    {
        await using var provider = CreateProvider(options => options.AgentOfflineAfter = TimeSpan.Zero);
        var identity = Identity();
        var second = identity with { InstanceId = InstanceId.From("billing-2"), Environment = EnvironmentId.From("prod") };
        var ingestion = default(IControlPlaneIngestion);
        await using (var scope = provider.CreateAsyncScope())
        {
            ingestion = scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>();
            await ingestion.RecordHeartbeatAsync(new ControlPlaneHeartbeat
            {
                Agent = identity,
                SentOnUtc = DateTimeOffset.UtcNow,
                LastAcknowledgedSequence = 10,
                PendingJournalEntries = 2,
                OldestJournalEntryOnUtc = DateTimeOffset.UtcNow.AddMinutes(-1)
            });
            await ingestion.RecordHeartbeatAsync(new ControlPlaneHeartbeat
            {
                Agent = identity,
                SentOnUtc = DateTimeOffset.UtcNow.AddSeconds(1),
                LastAcknowledgedSequence = 5
            });
            await ingestion.RecordHeartbeatAsync(new ControlPlaneHeartbeat { Agent = second, SentOnUtc = DateTimeOffset.UtcNow });
        }

        await using var queryScope = provider.CreateAsyncScope();
        var queries = queryScope.ServiceProvider.GetRequiredService<IControlPlaneQueryService>();
        var agents = await queries.GetAgentsAsync(identity.ServiceId, identity.Environment);
        var agent = Assert.Single(agents);
        Assert.Equal(10, agent.LastAcknowledgedSequence);
        Assert.Single(await queries.GetAgentsAsync(null, second.Environment));
        Assert.Equal(1, (await queries.GetDashboardAsync(identity.ServiceId, identity.Environment)).ConnectedInstances);
    }

    [Fact]
    public async Task CommandsHandleTargetingExpirationStaleResultsAndSummaries()
    {
        await using var provider = CreateProvider(options => options.CommandLeaseDuration = TimeSpan.Zero);
        var identity = Identity();
        var other = identity with { InstanceId = InstanceId.From("billing-2") };
        var now = DateTimeOffset.UtcNow;
        var targeted = Command(identity, now, target: identity.InstanceId);
        var untargeted = Command(identity, now.AddMilliseconds(1));
        var expired = Command(identity, now.AddMilliseconds(2), expires: now.AddSeconds(-1));

        await using (var scope = provider.CreateAsyncScope())
        {
            var service = scope.ServiceProvider.GetRequiredService<IControlPlaneCommandService>();
            Assert.Same(targeted, await service.ScheduleAsync(targeted));
            Assert.Equal(targeted.CommandId, (await service.ScheduleAsync(targeted)).CommandId);
            await service.ScheduleAsync(untargeted);
            await service.ScheduleAsync(expired);
        }

        ControlPlaneCommandEnvelope claimed;
        await using (var scope = provider.CreateAsyncScope())
        {
            var store = scope.ServiceProvider.GetRequiredService<IControlPlaneServerStore>();
            var otherClaim = Assert.Single(await store.ClaimCommandsAsync(other, 0, now.AddSeconds(1)));
            Assert.Equal(untargeted.CommandId, otherClaim.CommandId);
            claimed = Assert.Single(await store.ClaimCommandsAsync(identity, 10, now.AddSeconds(1)));
            Assert.Equal(targeted.CommandId, claimed.CommandId);
            await store.RecordCommandResultAsync(new ControlPlaneCommandResult
            {
                CommandId = Ulid.NewUlid(),
                Agent = identity,
                Status = ControlPlaneCommandStatus.Completed,
                OccurredOnUtc = now,
                DispatchToken = claimed.DispatchToken
            });
            await store.RecordCommandResultAsync(new ControlPlaneCommandResult
            {
                CommandId = targeted.CommandId,
                Agent = identity,
                Status = ControlPlaneCommandStatus.Completed,
                OccurredOnUtc = now,
                DispatchToken = Ulid.NewUlid()
            });
            Assert.Null(await store.GetCommandResultAsync(targeted.CommandId));
            await store.RecordCommandResultAsync(new ControlPlaneCommandResult
            {
                CommandId = targeted.CommandId,
                Agent = identity,
                Status = ControlPlaneCommandStatus.Completed,
                OccurredOnUtc = now.AddSeconds(2),
                Message = "done",
                Payload = [7],
                DispatchToken = claimed.DispatchToken
            });
            await store.RecordCommandResultAsync(new ControlPlaneCommandResult
            {
                CommandId = targeted.CommandId,
                Agent = identity,
                Status = ControlPlaneCommandStatus.Failed,
                OccurredOnUtc = now.AddSeconds(3),
                DispatchToken = claimed.DispatchToken
            });
        }

        await using var queryScope = provider.CreateAsyncScope();
        var queries = queryScope.ServiceProvider.GetRequiredService<IControlPlaneQueryService>();
        var summaries = await queries.GetCommandsAsync(0);
        Assert.Single(summaries);
        var all = await queries.GetCommandsAsync(5000);
        Assert.Equal(3, all.Count);
        Assert.Contains(all, item => item.CommandId == expired.CommandId && item.Status == ControlPlaneCommandStatus.Expired);
        Assert.Contains(all, item => item.CommandId == targeted.CommandId && item.TargetInstanceId == identity.InstanceId);
        var result = await queryScope.ServiceProvider.GetRequiredService<IControlPlaneCommandService>().GetResultAsync(targeted.CommandId);
        Assert.Equal("done", result.Message);
        Assert.Equal([7], result.Payload);
    }

    [Fact]
    public async Task TimeRangesFilterEveryOperationalReadModelAndAggregateDashboardActivity()
    {
        await using var provider = CreateProvider();
        var identity = Identity();
        var staleIdentity = identity with { InstanceId = InstanceId.From("billing-stale") };
        var now = DateTimeOffset.UtcNow;
        var since = now.AddDays(-7);
        var staleActionId = Ulid.NewUlid();
        var completedActionId = Ulid.NewUlid();
        var pendingActionId = Ulid.NewUlid();

        await IngestAsync(provider,
            Event(identity, staleActionId, 1, ControlPlaneEventKind.ActionCreated, now.AddDays(-10)),
            Event(identity, completedActionId, 2, ControlPlaneEventKind.ActionCreated, now.AddHours(-6)),
            Event(identity, completedActionId, 3, ControlPlaneEventKind.ActionCompleted, now.AddHours(-5)),
            Event(identity, pendingActionId, 4, ControlPlaneEventKind.ActionCreated, now.AddHours(-4)));

        var staleCommand = Command(identity, now.AddDays(-10));
        var recentCommand = Command(identity, now.AddHours(-1));
        await using (var scope = provider.CreateAsyncScope())
        {
            var ingestion = scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>();
            await ingestion.RecordHeartbeatAsync(new ControlPlaneHeartbeat
            {
                Agent = staleIdentity,
                SentOnUtc = now.AddDays(-10)
            });
            var commands = scope.ServiceProvider.GetRequiredService<IControlPlaneCommandService>();
            await commands.ScheduleAsync(staleCommand);
            await commands.ScheduleAsync(recentCommand);
        }

        await using var queryScope = provider.CreateAsyncScope();
        var queries = queryScope.ServiceProvider.GetRequiredService<IControlPlaneQueryService>();
        var actions = await queries.GetActionsAsync(new ControlPlaneActionQuery { SinceUtc = since });
        var dashboard = await queries.GetDashboardAsync(identity.ServiceId, identity.Environment, since);
        var agents = await queries.GetAgentsAsync(serviceId: null, environment: null, sinceUtc: since);
        var commandsInRange = await queries.GetCommandsAsync(500, since);

        Assert.Equal(2, actions.TotalCount);
        Assert.Equal(1, dashboard.Pending);
        Assert.Equal(1, dashboard.Completed);
        Assert.Equal(2, dashboard.Activity.Sum(point => point.Created));
        Assert.Equal(1, dashboard.Activity.Sum(point => point.Completed));
        Assert.InRange(dashboard.Activity.Count, 28, 30);
        Assert.Contains(dashboard.Activity, point => point.Created == 0 && point.Completed == 0);

        var oneDayDashboard = await queries.GetDashboardAsync(identity.ServiceId, identity.Environment, now.AddDays(-1));
        var thirtyDayDashboard = await queries.GetDashboardAsync(identity.ServiceId, identity.Environment, now.AddDays(-30));
        var oneHourDashboard = await queries.GetDashboardAsync(identity.ServiceId, identity.Environment, now.AddHours(-1));
        var threeHourDashboard = await queries.GetDashboardAsync(identity.ServiceId, identity.Environment, now.AddHours(-3));
        var sixHourDashboard = await queries.GetDashboardAsync(identity.ServiceId, identity.Environment, now.AddHours(-6));
        var emptyDashboard = await queries.GetDashboardAsync(ServiceId.From("missing"), identity.Environment, now.AddDays(-1));
        Assert.InRange(oneDayDashboard.Activity.Count, 24, 26);
        Assert.InRange(thirtyDayDashboard.Activity.Count, 30, 32);
        Assert.Empty(oneHourDashboard.Activity);
        Assert.Empty(threeHourDashboard.Activity);
        Assert.InRange(sixHourDashboard.Activity.Count, 12, 14);
        Assert.Empty(emptyDashboard.Activity);
        Assert.DoesNotContain(agents, item => item.InstanceId == staleIdentity.InstanceId);
        Assert.Contains(agents, item => item.InstanceId == identity.InstanceId);
        Assert.Equal(recentCommand.CommandId, Assert.Single(commandsInRange).CommandId);
    }

    [Fact]
    public async Task ServerServicesValidateInvalidInputsAndEmptyBatches()
    {
        await using var provider = CreateProvider();
        var identity = Identity();
        await using var scope = provider.CreateAsyncScope();
        var ingestion = scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>();
        var commands = scope.ServiceProvider.GetRequiredService<IControlPlaneCommandService>();

        Assert.Empty((await ingestion.IngestAsync(identity, [])).AcceptedEventIds);
        await Assert.ThrowsAsync<ArgumentNullException>(() => ingestion.IngestAsync(null, []).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => ingestion.IngestAsync(identity, null).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => ingestion.RecordHeartbeatAsync(null).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => commands.ScheduleAsync(null).AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => commands.ScheduleAsync(Command(identity, DateTimeOffset.UtcNow) with { CommandId = Ulid.Empty }).AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => commands.ScheduleAsync(Command(identity, DateTimeOffset.UtcNow) with { ContractVersion = 99 }).AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => commands.GetResultAsync(Ulid.Empty).AsTask());

        var invalid = Event(identity, Ulid.NewUlid(), 1, ControlPlaneEventKind.ActionCreated, DateTimeOffset.UtcNow) with
        {
            Agent = identity with { Capabilities = ["different"] }
        };
        Assert.Contains(invalid.EventId, (await ingestion.IngestAsync(identity, [invalid])).RejectedEventIds);

        var invalidAgents = new ControlPlaneAgentIdentity[]
        {
            null,
            identity with { ServiceId = ServiceId.From("other") },
            identity with { Environment = EnvironmentId.From("other") },
            identity with { InstanceId = InstanceId.From("other") },
            identity with { ApplicationVersion = "other" }
        };
        foreach (var invalidAgent in invalidAgents)
        {
            var value = Event(identity, Ulid.NewUlid(), 2, ControlPlaneEventKind.ActionCreated, DateTimeOffset.UtcNow) with
            {
                Agent = invalidAgent
            };
            Assert.Contains(value.EventId, (await ingestion.IngestAsync(identity, [value])).RejectedEventIds);
        }
    }

    [Fact]
    public void IngestionValidatesConstructorDependencies()
    {
        var store = SubstituteStore();
        var sanitizer = NSubstitute.Substitute.For<IControlPlanePayloadSanitizer>();
        var publisher = NSubstitute.Substitute.For<IControlPlaneChangePublisher>();
        Assert.Throws<ArgumentNullException>(() => new ControlPlaneIngestion(null, sanitizer, publisher));
        Assert.Throws<ArgumentNullException>(() => new ControlPlaneIngestion(store, null, publisher));
        Assert.Throws<ArgumentNullException>(() => new ControlPlaneIngestion(store, sanitizer, null));
        Assert.NotNull(new ControlPlaneIngestion(store, sanitizer, publisher, null));
    }

    [Fact]
    public void InternalStoresValidateConstructorDependencies()
    {
        var options = Options.Create(new MuleControlPlaneServerOptions());
        var dbOptions = new DbContextOptionsBuilder<ControlPlaneDbContext>().UseInMemoryDatabase(Guid.NewGuid().ToString()).Options;
        using var db = new ControlPlaneDbContext(dbOptions);
        Assert.Throws<ArgumentNullException>(() => new EntityFrameworkControlPlaneStore(null, options, TimeProvider.System));
        Assert.Throws<ArgumentNullException>(() => new EntityFrameworkControlPlaneStore(db, null, TimeProvider.System));
        Assert.Throws<ArgumentNullException>(() => new EntityFrameworkControlPlaneStore(db, options, null));
        Assert.Throws<ArgumentNullException>(() => new ControlPlaneCommandService(null, new ControlPlaneCommandSignal()));
        Assert.Throws<ArgumentNullException>(() => new ControlPlaneCommandService(SubstituteStore(), null));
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

    private static IControlPlaneServerStore SubstituteStore() => NSubstitute.Substitute.For<IControlPlaneServerStore>();

    private static async Task IngestAsync(ServiceProvider provider, params ControlPlaneEventEnvelope[] events)
    {
        await using var scope = provider.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>().IngestAsync(events[0].Agent, events);
    }

    private static ControlPlaneAgentIdentity Identity() => new()
    {
        ServiceId = ServiceId.From("billing"),
        Environment = EnvironmentId.From("test"),
        InstanceId = InstanceId.From("billing-1"),
        ApplicationVersion = "3.0.0",
        Capabilities = ["cancel", "replay"]
    };

    private static ControlPlaneEventEnvelope Event(
        ControlPlaneAgentIdentity identity,
        Ulid actionId,
        long sequence,
        ControlPlaneEventKind kind,
        DateTimeOffset occurredOnUtc,
        byte[] payload = null,
        string correlationId = null,
        ActionKey actionKey = default,
        string lane = "payments",
        IReadOnlyDictionary<string, string> metadata = null) => new()
        {
            EventId = Ulid.NewUlid(),
            Agent = identity,
            Sequence = sequence,
            Kind = kind,
            PayloadType = ContractType.From("mule.event.v1"),
            Payload = payload ?? Array.Empty<byte>(),
            OccurredOnUtc = occurredOnUtc,
            ActionId = actionId,
            ActionKey = actionKey,
            Lane = lane,
            CorrelationId = correlationId,
            Metadata = metadata ?? new Dictionary<string, string>()
        };

    private static ControlPlaneCommandEnvelope Command(
        ControlPlaneAgentIdentity identity,
        DateTimeOffset created,
        InstanceId? target = null,
        DateTimeOffset? expires = null) => new()
        {
            CommandId = Ulid.NewUlid(),
            Kind = ControlPlaneCommandKind.CancelAction,
            ServiceId = identity.ServiceId,
            Environment = identity.Environment,
            TargetInstanceId = target,
            PayloadType = ContractType.From("mule.cancel-action.v1"),
            CreatedOnUtc = created,
            ExpiresOnUtc = expires
        };
}
