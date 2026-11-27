namespace Mule.Scheduling.Tests;

using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using Mule.Configuration;
using Mule.Scheduling;
using NSubstitute;

public sealed class MuleSchedulingCoordinatorTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 27, 18, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task DefaultSchedulesAreRegisteredAndDueWorkIsGenerated()
    {
        await using var provider = BuildProvider(scheduling => scheduling.AddTask<SuccessfulTask>(
            MuleTaskName.From("cleanup.registered"),
            options => options.Cron = "* * * * *"));
        var coordinator = provider.GetRequiredService<MuleSchedulingCoordinator>();
        var storage = provider.GetRequiredService<IMuleSchedulingStorage>();

        await coordinator.RegisterDefaultsAsync(default);
        var schedule = await storage.FindScheduleAsync(MuleTaskName.From("cleanup.registered"));
        Assert.Equal(MuleScheduleSource.Registration, schedule.Source);

        provider.GetRequiredService<MutableTimeProvider>().Now = schedule.NextOccurrenceOnUtc!.Value;
        Assert.Equal(1, await coordinator.GenerateDueOccurrencesAsync(default));
        Assert.NotNull(await storage.GetNextOccurrenceOnUtcAsync(provider.GetRequiredService<MutableTimeProvider>().Now));
    }

    [Fact]
    public async Task DefaultRequestSchedulesSerializeTheirRequestSnapshot()
    {
        var request = new CoordinatorRequest("tenant-42");
        await using var provider = BuildProvider(scheduling => scheduling.AddTask<RequestTask, CoordinatorRequest>(
            MuleTaskName.From("request.registered"), request, options => options.Cron = "* * * * *"));

        await provider.GetRequiredService<MuleSchedulingCoordinator>().RegisterDefaultsAsync(default);

        var stored = await provider.GetRequiredService<IMuleSchedulingStorage>()
            .FindScheduleAsync(MuleTaskName.From("request.registered"));
        Assert.Contains("tenant-42", stored!.Request, StringComparison.Ordinal);
    }

    [Fact]
    public async Task CatchUpIsBoundedByPolicyAndMaximumOccurrences()
    {
        await using var provider = BuildProvider();
        var storage = provider.GetRequiredService<IMuleSchedulingStorage>();
        await storage.UpsertScheduleAsync(new MuleSchedule
        {
            Name = MuleTaskName.From("catch-up"),
            TaskKey = SuccessfulTask.Key,
            Cron = "* * * * *",
            Misfire = MuleMisfirePolicy.CatchUp,
            MaxCatchUpOccurrences = 10,
            MaxOccurrences = 2,
            NextOccurrenceOnUtc = Now.AddMinutes(-5),
            CreatedOnUtc = Now.AddHours(-1),
            UpdatedOnUtc = Now.AddHours(-1)
        });

        var generated = await provider.GetRequiredService<MuleSchedulingCoordinator>()
            .GenerateDueOccurrencesAsync(default);
        var first = Assert.Single(await storage.ClaimPendingOccurrencesAsync(Now, "reader", 10, TimeSpan.FromMinutes(1)));
        await storage.MarkOccurrenceCompletedAsync(first.Id, Now);
        var second = Assert.Single(await storage.ClaimPendingOccurrencesAsync(Now, "reader", 10, TimeSpan.FromMinutes(1)));
        var schedule = await storage.FindScheduleAsync(MuleTaskName.From("catch-up"));

        Assert.Equal(2, generated);
        Assert.NotEqual(first.Id, second.Id);
        Assert.Equal(MuleScheduleStatus.Completed, schedule.Status);
        Assert.Null(schedule.NextOccurrenceOnUtc);
    }

    [Fact]
    public async Task SkipMisfireAdvancesWithoutCreatingWork()
    {
        await using var provider = BuildProvider();
        var storage = provider.GetRequiredService<IMuleSchedulingStorage>();
        await storage.UpsertScheduleAsync(CreateDueSchedule("skip", MuleMisfirePolicy.Skip));

        Assert.Equal(0, await provider.GetRequiredService<MuleSchedulingCoordinator>().GenerateDueOccurrencesAsync(default));
        Assert.Null(await storage.GetNextOccurrenceOnUtcAsync(Now));
        Assert.True((await storage.FindScheduleAsync(MuleTaskName.From("skip"))).NextOccurrenceOnUtc > Now);
    }

    [Fact]
    public async Task MaterializationUsesOneBatchAndLinksEveryAction()
    {
        var client = new RecordingClient();
        await using var provider = BuildProvider(client: client);
        var storage = provider.GetRequiredService<IMuleSchedulingStorage>();
        var first = await storage.AddOccurrenceAsync(CreateOccurrence("first"));
        var second = await storage.AddOccurrenceAsync(CreateOccurrence("second"));

        Assert.Equal(2, await provider.GetRequiredService<MuleSchedulingCoordinator>()
            .MaterializePendingOccurrencesAsync(default));

        var batch = Assert.Single(client.Batches);
        Assert.Equal(2, batch.Count);
        foreach (var intent in batch) intent.Configure(new EnqueueOptions());
        Assert.All(new[] { await storage.FindOccurrenceAsync(first.Id), await storage.FindOccurrenceAsync(second.Id) }, occurrence =>
        {
            Assert.Equal(MuleTaskOccurrenceStatus.Enqueued, occurrence.Status);
            Assert.NotNull(occurrence.ActionId);
        });
    }

    [Fact]
    public async Task MaterializationTransfersOccurrenceMetadataAndEmptyQueueReturnsZero()
    {
        var client = new RecordingClient();
        await using var provider = BuildProvider(
            scheduling => scheduling.Configure(settings =>
            {
                settings.LockTimeout = TimeSpan.Zero;
                settings.MaterializationRetryDelay = TimeSpan.Zero;
            }),
            client);
        var storage = provider.GetRequiredService<IMuleSchedulingStorage>();
        var occurrence = CreateOccurrence("metadata");
        occurrence.Lane = "billing";
        occurrence.CorrelationId = "trace-42";
        occurrence.Metadata = "{\"tenant\":\"42\"}";
        await storage.AddOccurrenceAsync(occurrence);
        var nullMetadata = CreateOccurrence("null-metadata");
        nullMetadata.Metadata = "null";
        await storage.AddOccurrenceAsync(nullMetadata);
        var coordinator = provider.GetRequiredService<MuleSchedulingCoordinator>();

        Assert.Equal(2, await coordinator.MaterializePendingOccurrencesAsync(default));
        Assert.Equal(0, await coordinator.MaterializePendingOccurrencesAsync(default));
        var intents = Assert.Single(client.Batches).ToArray();
        var configured = intents.Select(intent =>
        {
            var options = new EnqueueOptions();
            intent.Configure(options);
            return options;
        }).ToArray();
        var options = Assert.Single(configured, value => value.Metadata.ContainsKey("tenant"));
        Assert.Equal("billing", options.Lane);
        Assert.Equal("trace-42", options.CorrelationId);
        Assert.Equal("42", options.Metadata["tenant"]);
    }

    [Fact]
    public async Task CleanupUsesConfiguredFallbacksAndNextDueChoosesEarliestItem()
    {
        await using var provider = BuildProvider(scheduling => scheduling.Configure(settings =>
        {
            settings.CompletedOccurrenceRetention = TimeSpan.Zero;
            settings.CleanupBatchSize = 0;
        }));
        var storage = provider.GetRequiredService<IMuleSchedulingStorage>();
        var occurrence = await storage.AddOccurrenceAsync(CreateOccurrence("cleanup"));
        await storage.MarkOccurrenceCompletedAsync(occurrence.Id, Now.AddDays(-31));
        await storage.UpsertScheduleAsync(CreateDueSchedule("next", MuleMisfirePolicy.RunOnce));
        var coordinator = provider.GetRequiredService<MuleSchedulingCoordinator>();

        Assert.Equal(Now.AddMinutes(-5), await coordinator.GetNextDueOnUtcAsync(default));
        Assert.Equal(1, await coordinator.CleanupAsync(default));
        Assert.Null(await storage.FindOccurrenceAsync(occurrence.Id));
    }

    [Fact]
    public async Task FailedBatchIsReleasedForAConfiguredRetry()
    {
        var client = new RecordingClient { Failure = new InvalidOperationException("storage unavailable") };
        await using var provider = BuildProvider(
            scheduling => scheduling.Configure(settings => settings.MaterializationRetryDelay = TimeSpan.Zero),
            client);
        var storage = provider.GetRequiredService<IMuleSchedulingStorage>();
        var occurrence = await storage.AddOccurrenceAsync(CreateOccurrence("retry"));

        await Assert.ThrowsAsync<InvalidOperationException>(() => provider.GetRequiredService<MuleSchedulingCoordinator>()
            .MaterializePendingOccurrencesAsync(default));

        var stored = await storage.FindOccurrenceAsync(occurrence.Id);
        Assert.Equal(MuleTaskOccurrenceStatus.Pending, stored.Status);
        Assert.Equal(1, stored.MaterializationAttempts);
        Assert.Equal(Now.AddSeconds(5), stored.NotBeforeUtc);
        Assert.Contains("storage unavailable", stored.LastError);
    }

    [Fact]
    public async Task CancellationDuringBatchMaterializationIsPropagatedWithoutRelease()
    {
        using var cancellation = new CancellationTokenSource();
        var client = new RecordingClient { CancelOnEnqueue = cancellation };
        await using var provider = BuildProvider(client: client);
        var storage = provider.GetRequiredService<IMuleSchedulingStorage>();
        var occurrence = await storage.AddOccurrenceAsync(CreateOccurrence("cancelled-batch"));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => provider
            .GetRequiredService<MuleSchedulingCoordinator>()
            .MaterializePendingOccurrencesAsync(cancellation.Token));

        Assert.Equal(MuleTaskOccurrenceStatus.Claimed, (await storage.FindOccurrenceAsync(occurrence.Id)).Status);
    }

    [Fact]
    public async Task SkipOverlapCreatesATerminalOccurrenceWhenEarlierWorkIsActive()
    {
        await using var provider = BuildProvider();
        var storage = provider.GetRequiredService<IMuleSchedulingStorage>();
        var schedule = CreateDueSchedule("skip-overlap", MuleMisfirePolicy.RunOnce);
        schedule.Overlap = MuleOverlapPolicy.Skip;
        schedule = await storage.UpsertScheduleAsync(schedule);
        var active = CreateOccurrence("skip-overlap-active");
        active.ScheduleId = schedule.Id;
        await storage.AddOccurrenceAsync(active);
        var due = schedule.NextOccurrenceOnUtc!.Value;

        Assert.Equal(1, await provider.GetRequiredService<MuleSchedulingCoordinator>()
            .GenerateDueOccurrencesAsync(default));

        var generated = CreateOccurrence($"{schedule.Name.Value}:{due.UtcTicks}");
        generated.ScheduleId = schedule.Id;
        generated = await storage.AddOccurrenceAsync(generated);
        Assert.Equal(MuleTaskOccurrenceStatus.Skipped, generated.Status);
        Assert.Equal(Now, generated.CompletedOnUtc);
    }

    [Fact]
    public async Task CatchUpHonorsLookbackAndStopsAtScheduleEnd()
    {
        await using var provider = BuildProvider();
        var storage = provider.GetRequiredService<IMuleSchedulingStorage>();
        var outsideLookback = CreateDueSchedule("outside-lookback", MuleMisfirePolicy.CatchUp);
        outsideLookback.NextOccurrenceOnUtc = Now.AddDays(-10);
        outsideLookback.MaxMisfireLookback = TimeSpan.FromDays(1);
        outsideLookback.MaxCatchUpOccurrences = 1;
        await storage.UpsertScheduleAsync(outsideLookback);
        var ending = CreateDueSchedule("ending-catchup", MuleMisfirePolicy.CatchUp);
        ending.EndsOnUtc = ending.NextOccurrenceOnUtc;
        await storage.UpsertScheduleAsync(ending);
        var exhausted = CreateDueSchedule("exhausted-lookback", MuleMisfirePolicy.CatchUp);
        exhausted.NextOccurrenceOnUtc = Now.AddDays(-10);
        exhausted.MaxMisfireLookback = TimeSpan.FromDays(1);
        exhausted.EndsOnUtc = Now.AddDays(-2);
        await storage.UpsertScheduleAsync(exhausted);

        Assert.Equal(2, await provider.GetRequiredService<MuleSchedulingCoordinator>()
            .GenerateDueOccurrencesAsync(default));
    }

    [Fact]
    public async Task GeneratorDefensivelyIgnoresSchedulesWithoutDueTimeOrLease()
    {
        await using var provider = BuildProvider();
        var coordinator = provider.GetRequiredService<MuleSchedulingCoordinator>();
        var storage = Substitute.For<IMuleSchedulingStorage>();
        var method = typeof(MuleSchedulingCoordinator).GetMethod(
            "GenerateAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var withoutDue = CreateDueSchedule("without-due", MuleMisfirePolicy.RunOnce);
        withoutDue.NextOccurrenceOnUtc = null;
        withoutDue.ClaimToken = Ulid.NewUlid();
        var withoutLease = CreateDueSchedule("without-lease", MuleMisfirePolicy.RunOnce);

        var first = (Task<int>)method.Invoke(coordinator, [storage, withoutDue, Now, default(CancellationToken)])!;
        var second = (Task<int>)method.Invoke(coordinator, [storage, withoutLease, Now, default(CancellationToken)])!;

        Assert.Equal(0, await first);
        Assert.Equal(0, await second);
    }

    [Fact]
    public async Task InternalActionPropagatesCooperativeTaskCancellation()
    {
        using var cancellation = new CancellationTokenSource();
        await using var provider = BuildProvider(
            includeCancellationTask: true,
            cancellationSource: cancellation);
        var storage = provider.GetRequiredService<IMuleSchedulingStorage>();
        var occurrence = await storage.AddOccurrenceAsync(CreateOccurrence("cooperative-cancel", CancellationTask.Key));
        var action = CreateDurableAction(Ulid.NewUlid());
        var context = new MuleActionContext<MuleScheduledTaskInvocation>(
            action,
            provider,
            new(occurrence.Id, occurrence.Name.Value, occurrence.TaskKey.Value, null, occurrence.ScheduledOnUtc));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await ActivatorUtilities.CreateInstance<MuleScheduledTaskAction>(provider)
                .ExecuteAsync(context, cancellation.Token));

        Assert.Equal(MuleTaskOccurrenceStatus.Running, (await storage.FindOccurrenceAsync(occurrence.Id)).Status);
    }

    [Fact]
    public async Task InternalActionExecutesRegisteredTaskAndCompletesOccurrence()
    {
        var sink = new ExecutionSink();
        await using var provider = BuildProvider(sink: sink);
        var storage = provider.GetRequiredService<IMuleSchedulingStorage>();
        var occurrence = await storage.AddOccurrenceAsync(CreateOccurrence("execute"));
        var actionId = Ulid.NewUlid();
        var invocation = new MuleScheduledTaskInvocation(
            occurrence.Id, occurrence.Name.Value, occurrence.TaskKey.Value, null, occurrence.ScheduledOnUtc);
        var action = CreateDurableAction(actionId);
        var context = new MuleActionContext<MuleScheduledTaskInvocation>(action, provider, invocation);

        await ActivatorUtilities.CreateInstance<MuleScheduledTaskAction>(provider).ExecuteAsync(context, default);

        Assert.Single(sink.Executions);
        Assert.Equal(MuleTaskOccurrenceStatus.Completed, (await storage.FindOccurrenceAsync(occurrence.Id)).Status);
    }

    [Fact]
    public void InternalInvocationRoundTripsThroughTheProductionSerializer()
    {
        var serializer = new JsonMuleSerializer();
        var value = new MuleScheduledTaskInvocation(
            Ulid.NewUlid(),
            "billing.invoice.100",
            "billing.invoice.v1",
            "{\"customer\":100}",
            Now);

        var restored = (MuleScheduledTaskInvocation)serializer.Deserialize(
            serializer.Serialize(value),
            typeof(MuleScheduledTaskInvocation));

        Assert.Equal(value, restored);
    }

    [Theory]
    [InlineData(0, MuleTaskOccurrenceStatus.Enqueued)]
    [InlineData(2, MuleTaskOccurrenceStatus.Failed)]
    public async Task InternalActionKeepsRetriesActiveAndMarksExhaustion(int attempts, MuleTaskOccurrenceStatus expected)
    {
        await using var provider = BuildProvider(includeFailingTask: true);
        var storage = provider.GetRequiredService<IMuleSchedulingStorage>();
        var occurrence = CreateOccurrence($"failure-{attempts}", FailingTask.Key);
        occurrence = await storage.AddOccurrenceAsync(occurrence);
        var action = CreateDurableAction(Ulid.NewUlid());
        action.Attempts = attempts;
        var context = new MuleActionContext<MuleScheduledTaskInvocation>(
            action,
            provider,
            new(occurrence.Id, occurrence.Name.Value, occurrence.TaskKey.Value, null, occurrence.ScheduledOnUtc));

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await ActivatorUtilities.CreateInstance<MuleScheduledTaskAction>(provider).ExecuteAsync(context, default));

        var stored = await storage.FindOccurrenceAsync(occurrence.Id);
        Assert.Equal(expected, stored.Status);
        Assert.Contains("expected failure", stored.LastError);
    }

    private static ServiceProvider BuildProvider(
        Action<IMuleSchedulingBuilder> configure = null,
        RecordingClient client = null,
        ExecutionSink sink = null,
        bool includeFailingTask = false,
        bool includeCancellationTask = false,
        CancellationTokenSource cancellationSource = null)
    {
        var services = new ServiceCollection();
        var clock = new MutableTimeProvider { Now = Now };
        services.AddSingleton(clock);
        services.AddSingleton<TimeProvider>(clock);
        services.AddSingleton(sink ?? new ExecutionSink());
        if (cancellationSource != null) services.AddSingleton(cancellationSource);
        services.AddMule(mule =>
        {
            mule.Configure(settings => settings.MaxAttempts = 3);
            mule.UseScheduling(scheduling =>
            {
                scheduling.AddTask<SuccessfulTask>();
                if (includeFailingTask) scheduling.AddTask<FailingTask>();
                if (includeCancellationTask) scheduling.AddTask<CancellationTask>();
                configure?.Invoke(scheduling);
            });
        });
        services.RemoveAll<IMuleClient>();
        services.AddScoped<IMuleClient>(_ => client ?? new RecordingClient());
        return services.BuildServiceProvider();
    }

    private static MuleSchedule CreateDueSchedule(string name, MuleMisfirePolicy misfire) => new()
    {
        Name = MuleTaskName.From(name),
        TaskKey = SuccessfulTask.Key,
        Cron = "* * * * *",
        Misfire = misfire,
        NextOccurrenceOnUtc = Now.AddMinutes(-5),
        CreatedOnUtc = Now.AddHours(-1),
        UpdatedOnUtc = Now.AddHours(-1)
    };

    private static MuleTaskOccurrence CreateOccurrence(string name, MuleTaskKey? key = null) => new()
    {
        Name = MuleTaskName.From(name),
        TaskKey = key ?? SuccessfulTask.Key,
        ScheduledOnUtc = Now,
        NotBeforeUtc = Now,
        CreatedOnUtc = Now,
        UpdatedOnUtc = Now
    };

    private static DurableAction CreateDurableAction(Ulid id) => new()
    {
        Id = id,
        Key = MuleScheduledTaskAction.Key,
        Lane = MuleSettings.DefaultLane,
        Status = DurableActionStatus.Locked,
        CreatedOnUtc = Now
    };

    private sealed class MutableTimeProvider : TimeProvider
    {
        public DateTimeOffset Now { get; set; }
        public override DateTimeOffset GetUtcNow() => Now;
    }

    private sealed class RecordingClient : IMuleClient
    {
        public List<IReadOnlyCollection<MuleIntent>> Batches { get; } = [];
        public Exception Failure { get; init; }
        public CancellationTokenSource CancelOnEnqueue { get; init; }

        public ValueTask<Ulid> EnqueueAsync<TPayload>(ActionKey key, TPayload payload, CancellationToken cancellationToken = default)
            => ValueTask.FromResult(Ulid.NewUlid());

        public ValueTask<Ulid> EnqueueAsync<TPayload>(ActionKey key, TPayload payload, Action<EnqueueOptions> configure, CancellationToken cancellationToken = default)
            => ValueTask.FromResult(Ulid.NewUlid());

        public ValueTask<IReadOnlyCollection<Ulid>> EnqueueManyAsync(IEnumerable<MuleIntent> intents, CancellationToken cancellationToken = default)
        {
            var batch = intents.ToArray();
            Batches.Add(batch);
            if (CancelOnEnqueue != null)
            {
                CancelOnEnqueue.Cancel();
                throw new OperationCanceledException(CancelOnEnqueue.Token);
            }
            if (Failure != null) throw Failure;
            return ValueTask.FromResult<IReadOnlyCollection<Ulid>>(batch.Select(_ => Ulid.NewUlid()).ToArray());
        }
    }

    private sealed class SuccessfulTask(ExecutionSink sink) : IMuleTask
    {
        public static MuleTaskKey Key => MuleTaskKey.From("tests.coordinator-success.v1");
        public ValueTask ExecuteAsync(MuleTaskContext context, CancellationToken cancellationToken)
        {
            sink.Executions.Add(context);
            return ValueTask.CompletedTask;
        }
    }

    private sealed record CoordinatorRequest(string Tenant);

    private sealed class RequestTask : IMuleTask<CoordinatorRequest>
    {
        public static MuleTaskKey Key => MuleTaskKey.From("tests.coordinator-request.v1");
        public ValueTask ExecuteAsync(MuleTaskContext<CoordinatorRequest> context, CancellationToken cancellationToken)
            => ValueTask.CompletedTask;
    }

    private sealed class FailingTask : IMuleTask
    {
        public static MuleTaskKey Key => MuleTaskKey.From("tests.coordinator-failure.v1");
        public ValueTask ExecuteAsync(MuleTaskContext context, CancellationToken cancellationToken)
            => throw new InvalidOperationException("expected failure");
    }

    private sealed class CancellationTask(CancellationTokenSource source) : IMuleTask
    {
        public static MuleTaskKey Key => MuleTaskKey.From("tests.coordinator-cancellation.v1");
        public ValueTask ExecuteAsync(MuleTaskContext context, CancellationToken cancellationToken)
        {
            source.Cancel();
            throw new OperationCanceledException(cancellationToken);
        }
    }

    private sealed class ExecutionSink
    {
        public List<MuleTaskContext> Executions { get; } = [];
    }
}
