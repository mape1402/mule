namespace Mule.Results.Tests;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Mule.Configuration;
using Mule.Execution;
using Mule.Lifecycle;
using NSubstitute;

public sealed class MuleResultsTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 27, 20, 0, 0, TimeSpan.Zero);
    private static readonly ActionKey Key = ActionKey.From("tests.results.action");

    [Fact]
    public async Task InMemoryStorage_Should_Sequence_Clone_And_Upsert_Data()
    {
        var storage = new InMemoryMuleResultsStorage();
        var actionId = Ulid.NewUlid();
        var first = await storage.AddProgressAsync(Progress(actionId, "one"));
        var second = await storage.AddProgressAsync(Progress(actionId, "two"));

        Assert.Equal(1, first.Sequence);
        Assert.Equal(2, second.Sequence);
        first.Message = "changed";
        var entries = await storage.GetProgressAsync(actionId);
        Assert.Equal(["one", "two"], entries.Select(x => x.Message));
        Assert.Empty(await storage.GetProgressAsync(Ulid.NewUlid()));

        var created = Now.AddMinutes(-1);
        var original = await storage.UpsertResultAsync(Result(actionId, "first", created));
        original.Payload = "changed";
        var updated = await storage.UpsertResultAsync(Result(actionId, "second", Now));
        Assert.Equal(created, updated.CreatedOnUtc);
        Assert.Equal("second", (await storage.GetResultAsync(actionId)).Payload);
        Assert.Null(await storage.GetResultAsync(Ulid.NewUlid()));

        await Assert.ThrowsAsync<ArgumentNullException>(async () => await storage.AddProgressAsync(null));
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await storage.UpsertResultAsync(null));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await storage.GetProgressAsync(actionId, new CancellationToken(true)));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await storage.GetResultAsync(actionId, new CancellationToken(true)));
    }

    [Fact]
    public void ExecutionContext_Should_Nest_Restore_And_Dispose_Idempotently()
    {
        var accessor = new MuleResultContextAccessor();
        var outerAction = Action();
        var innerAction = Action();
        Assert.Null(accessor.Current);
        Assert.Throws<ArgumentNullException>(() => accessor.Begin(null));

        var outer = accessor.Begin(outerAction);
        Assert.Equal(outerAction, accessor.Current.Action);
        using (accessor.Begin(innerAction))
            Assert.Equal(innerAction, accessor.Current.Action);
        Assert.Equal(outerAction, accessor.Current.Action);
        outer.Dispose();
        outer.Dispose();
        Assert.Null(accessor.Current);
    }

    [Fact]
    public async Task Reporter_Should_Persist_Progress_And_Buffer_Result()
    {
        var storage = new InMemoryMuleResultsStorage();
        var lifecycle = Substitute.For<IMuleLifecycleObserver>();
        var accessor = new MuleResultContextAccessor();
        var reporter = Reporter(storage, lifecycle, accessor, new MuleResultsOptions
        {
            IncludePayloadInLifecycleEvents = true
        });
        var action = Action();
        using var services = new ServiceCollection().BuildServiceProvider();
        var context = new MuleActionContext(action, services);
        using var execution = accessor.Begin(action);

        var progress = await reporter.ReportProgressAsync(context, new Payload("working"), options =>
        {
            options.Percent = 40;
            options.Message = "Processing";
            options.Version = 2;
        });
        await reporter.SetResultAsync(context, new Payload("done"), options => options.Version = 3);

        Assert.Equal(1, progress.Sequence);
        Assert.Equal(40, progress.Percent);
        Assert.Equal("Processing", progress.Message);
        Assert.Equal(2, progress.ProgressVersion);
        Assert.Contains("working", progress.Payload);
        Assert.Equal(3, accessor.Current.PendingResult.ResultVersion);
        var lifecycleEvent = Assert.Single(lifecycle.ReceivedCalls()
            .Select(x => x.GetArguments().FirstOrDefault())
            .OfType<MuleLifecycleEvent>());
        var payload = Assert.IsType<MuleActionProgressEvent>(lifecycleEvent.Payload);
        Assert.Equal(progress.Id, payload.ProgressId);
        Assert.Equal(1, payload.Sequence);
        Assert.Equal(40, payload.Percent);
        Assert.Equal("Processing", payload.Message);
        Assert.Equal(2, payload.PayloadVersion);
        Assert.Contains(nameof(Payload), payload.PayloadType);
        Assert.Contains("working", payload.Payload);
    }

    [Fact]
    public async Task Reporter_Should_Validate_Context_Values_And_Options()
    {
        var storage = new InMemoryMuleResultsStorage();
        var lifecycle = Substitute.For<IMuleLifecycleObserver>();
        var accessor = new MuleResultContextAccessor();
        var reporter = Reporter(storage, lifecycle, accessor);
        var action = Action();
        using var services = new ServiceCollection().BuildServiceProvider();
        var context = new MuleActionContext(action, services);

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await reporter.ReportProgressAsync(context, new Payload("outside")));
        using (accessor.Begin(action))
        {
            await Assert.ThrowsAsync<ArgumentNullException>(async () =>
                await reporter.ReportProgressAsync<Payload>(null, new Payload("value")));
            await Assert.ThrowsAsync<ArgumentNullException>(async () =>
                await reporter.ReportProgressAsync(context, (Payload)null));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
                await reporter.ReportProgressAsync(context, new Payload("low"), x => x.Percent = -1));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
                await reporter.ReportProgressAsync(context, new Payload("high"), x => x.Percent = 101));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
                await reporter.ReportProgressAsync(context, new Payload("version"), x => x.Version = 0));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
                await reporter.SetResultAsync(context, new Payload("version"), x => x.Version = 0));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                await reporter.SetResultAsync(context, new Payload("cancel"), cancellationToken: new CancellationToken(true)));
            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await reporter.SetResultAsync(new MuleActionContext(Action(), services), new Payload("other")));
        }
    }

    [Fact]
    public async Task Reporter_Should_Apply_Lifecycle_Payload_Privacy_And_Size_Limits()
    {
        var action = Action();
        using var services = new ServiceCollection().BuildServiceProvider();
        var context = new MuleActionContext(action, services);
        foreach (var options in new[]
        {
            new MuleResultsOptions { IncludePayloadInLifecycleEvents = false },
            new MuleResultsOptions { IncludePayloadInLifecycleEvents = true, MaximumLifecyclePayloadLength = -1 }
        })
        {
            var lifecycle = Substitute.For<IMuleLifecycleObserver>();
            var accessor = new MuleResultContextAccessor();
            var reporter = Reporter(new InMemoryMuleResultsStorage(), lifecycle, accessor, options);
            using var execution = accessor.Begin(action);
            await reporter.ReportProgressAsync(context, new Payload("hidden"));
            var lifecycleEvent = (MuleLifecycleEvent)lifecycle.ReceivedCalls().Single().GetArguments()[0];
            Assert.Null(Assert.IsType<MuleActionProgressEvent>(lifecycleEvent.Payload).Payload);
        }
    }

    [Fact]
    public async Task ExecutionFilter_Should_Commit_Only_Successful_NonDeferred_Results()
    {
        var storage = new InMemoryMuleResultsStorage();
        var lifecycle = Substitute.For<IMuleLifecycleObserver>();
        var accessor = new MuleResultContextAccessor();
        var filter = Filter(storage, lifecycle, accessor, new MuleResultsOptions { IncludePayloadInLifecycleEvents = true });
        using var services = new ServiceCollection().BuildServiceProvider();
        var action = Action();
        var context = new MuleExecutionFilterContext(action, services);

        await filter.ExecuteAsync(context, _ =>
        {
            accessor.Current.PendingResult = Result(action.Id, "success", Now);
            return ValueTask.CompletedTask;
        }, default);

        Assert.Equal("success", (await storage.GetResultAsync(action.Id)).Payload);
        var resultEvent = (MuleLifecycleEvent)lifecycle.ReceivedCalls().Single().GetArguments()[0];
        var payload = Assert.IsType<MuleActionResultEvent>(resultEvent.Payload);
        Assert.Contains(nameof(Payload), payload.PayloadType);
        Assert.Equal(1, payload.PayloadVersion);
        Assert.Equal("success", payload.Payload);
        Assert.Null(accessor.Current);

        var deferredAction = Action();
        var deferred = new MuleExecutionFilterContext(deferredAction, services);
        await filter.ExecuteAsync(deferred, _ =>
        {
            accessor.Current.PendingResult = Result(deferredAction.Id, "deferred", Now);
            deferred.DeferUntil(Now.AddMinutes(1), DeferralReason.From("wait"));
            return ValueTask.CompletedTask;
        }, default);
        Assert.Null(await storage.GetResultAsync(deferredAction.Id));

        var emptyAction = Action();
        await filter.ExecuteAsync(new MuleExecutionFilterContext(emptyAction, services), _ => ValueTask.CompletedTask, default);
        Assert.Null(await storage.GetResultAsync(emptyAction.Id));

        var failedAction = Action();
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await filter.ExecuteAsync(
            new MuleExecutionFilterContext(failedAction, services), _ =>
            {
                accessor.Current.PendingResult = Result(failedAction.Id, "discard", Now);
                throw new InvalidOperationException("expected");
            }, default));
        Assert.Null(await storage.GetResultAsync(failedAction.Id));
        Assert.Null(accessor.Current);
    }

    [Fact]
    public async Task ExecutionFilter_Should_Validate_Dependencies_And_Arguments()
    {
        var storage = new InMemoryMuleResultsStorage();
        var lifecycle = Substitute.For<IMuleLifecycleObserver>();
        var accessor = new MuleResultContextAccessor();
        var options = Options.Create(new MuleResultsOptions());
        Assert.Throws<ArgumentNullException>(() => new MuleResultsExecutionFilter(null, storage, lifecycle, options));
        Assert.Throws<ArgumentNullException>(() => new MuleResultsExecutionFilter(accessor, null, lifecycle, options));
        Assert.Throws<ArgumentNullException>(() => new MuleResultsExecutionFilter(accessor, storage, null, options));
        Assert.Throws<ArgumentNullException>(() => new MuleResultsExecutionFilter(accessor, storage, lifecycle, null));
        var filter = new MuleResultsExecutionFilter(accessor, storage, lifecycle, options);
        using var services = new ServiceCollection().BuildServiceProvider();
        await Assert.ThrowsAsync<ArgumentNullException>(async () =>
            await filter.ExecuteAsync(null, _ => ValueTask.CompletedTask, default));
        await Assert.ThrowsAsync<ArgumentNullException>(async () =>
            await filter.ExecuteAsync(new MuleExecutionFilterContext(Action(), services), null, default));
    }

    [Fact]
    public async Task ExecutionFilter_Should_Hide_Result_Payload_When_Publication_Is_Disabled_Or_Too_Large()
    {
        using var services = new ServiceCollection().BuildServiceProvider();
        foreach (var options in new[]
                 {
                     new MuleResultsOptions { IncludePayloadInLifecycleEvents = false },
                     new MuleResultsOptions { IncludePayloadInLifecycleEvents = true, MaximumLifecyclePayloadLength = -1 }
                 })
        {
            var storage = new InMemoryMuleResultsStorage();
            var lifecycle = Substitute.For<IMuleLifecycleObserver>();
            var accessor = new MuleResultContextAccessor();
            var filter = Filter(storage, lifecycle, accessor, options);
            var action = Action();
            await filter.ExecuteAsync(new MuleExecutionFilterContext(action, services), _ =>
            {
                accessor.Current.PendingResult = Result(action.Id, "hidden", Now);
                return ValueTask.CompletedTask;
            }, default);

            var resultEvent = (MuleLifecycleEvent)lifecycle.ReceivedCalls().Single().GetArguments()[0];
            Assert.Null(Assert.IsType<MuleActionResultEvent>(resultEvent.Payload).Payload);
        }
    }

    [Fact]
    public void Reporter_Should_Validate_Dependencies()
    {
        var serializer = new JsonMuleSerializer();
        var storage = new InMemoryMuleResultsStorage();
        var lifecycle = Substitute.For<IMuleLifecycleObserver>();
        var accessor = new MuleResultContextAccessor();
        var options = Options.Create(new MuleResultsOptions());
        var time = new FixedTimeProvider();
        Assert.Throws<ArgumentNullException>(() => new MuleResultReporter(null, storage, lifecycle, accessor, options, time));
        Assert.Throws<ArgumentNullException>(() => new MuleResultReporter(serializer, null, lifecycle, accessor, options, time));
        Assert.Throws<ArgumentNullException>(() => new MuleResultReporter(serializer, storage, null, accessor, options, time));
        Assert.Throws<ArgumentNullException>(() => new MuleResultReporter(serializer, storage, lifecycle, null, options, time));
        Assert.Throws<ArgumentNullException>(() => new MuleResultReporter(serializer, storage, lifecycle, accessor, null, time));
        Assert.Throws<ArgumentNullException>(() => new MuleResultReporter(serializer, storage, lifecycle, accessor, options, null));
    }

    [Fact]
    public async Task Extensions_And_Registration_Should_Resolve_Public_API()
    {
        Assert.Throws<ArgumentNullException>(() => MuleActionResultExtensions.SetResultAsync<Payload>(null, new Payload("x")));
        Assert.Throws<ArgumentNullException>(() => MuleActionResultExtensions.ReportProgressAsync<Payload>(null, new Payload("x")));
        Assert.Throws<ArgumentNullException>(() => MuleResultsRegistrationExtensions.UseResults(null));
        var reporter = Substitute.For<IMuleResultReporter>();
        var services = new ServiceCollection().AddSingleton(reporter).BuildServiceProvider();
        var context = new MuleActionContext(Action(), services);
        await context.ReportProgressAsync(new Payload("progress"));
        await context.SetResultAsync(new Payload("result"));
        await reporter.Received().ReportProgressAsync(context, Arg.Any<Payload>(), null, Arg.Any<CancellationToken>());
        await reporter.Received().SetResultAsync(context, Arg.Any<Payload>(), null, Arg.Any<CancellationToken>());

        var collection = new ServiceCollection();
        collection.AddMule(mule => mule.UseResults(options => options.IncludePayloadInLifecycleEvents = true));
        await using var provider = collection.BuildServiceProvider();
        using var scope = provider.CreateScope();
        Assert.IsType<InMemoryMuleResultsStorage>(provider.GetRequiredService<IMuleResultsStorage>());
        Assert.IsType<MuleResultReporter>(scope.ServiceProvider.GetRequiredService<IMuleResultReporter>());
        Assert.Contains(scope.ServiceProvider.GetServices<IMuleExecutionFilter>(), item => item is MuleResultsExecutionFilter);
        Assert.True(provider.GetRequiredService<IOptions<MuleResultsOptions>>().Value.IncludePayloadInLifecycleEvents);
    }

    private static MuleResultReporter Reporter(
        IMuleResultsStorage storage,
        IMuleLifecycleObserver lifecycle,
        MuleResultContextAccessor accessor,
        MuleResultsOptions options = null)
        => new(
            new JsonMuleSerializer(),
            storage,
            lifecycle,
            accessor,
            Options.Create(options ?? new MuleResultsOptions()),
            new FixedTimeProvider());

    private static MuleResultsExecutionFilter Filter(
        IMuleResultsStorage storage,
        IMuleLifecycleObserver lifecycle,
        MuleResultContextAccessor accessor,
        MuleResultsOptions options = null)
        => new(accessor, storage, lifecycle, Options.Create(options ?? new MuleResultsOptions()));

    private static DurableAction Action() => new()
    {
        Id = Ulid.NewUlid(),
        Key = Key,
        Lane = "results",
        CorrelationId = "corr"
    };

    private static MuleActionProgress Progress(Ulid actionId, string message) => new()
    {
        ActionId = actionId,
        Message = message,
        ProgressType = typeof(Payload).AssemblyQualifiedName,
        Payload = "{}",
        OccurredOnUtc = Now
    };

    private static MuleActionResult Result(Ulid actionId, string payload, DateTimeOffset created) => new()
    {
        ActionId = actionId,
        ResultType = typeof(Payload).AssemblyQualifiedName,
        Payload = payload,
        CreatedOnUtc = created,
        UpdatedOnUtc = Now
    };

    private sealed record Payload(string Value);

    private sealed class FixedTimeProvider : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => Now;
    }
}
