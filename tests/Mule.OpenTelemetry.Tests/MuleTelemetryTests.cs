namespace Mule.OpenTelemetry.Tests;

using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Mule.Configuration;
using Mule.Execution;
using Mule.Lifecycle;

public sealed class MuleTelemetryTests
{
    private static readonly ActionKey Key = ActionKey.From("payments.capture.v1");

    [Fact]
    public async Task ExecutionCreatesDurableChildSpansAndAttemptMetrics()
    {
        var options = Options.Create(new MuleOpenTelemetryOptions());
        using var telemetry = new MuleTelemetryInstrumentation(options);
        var activities = new List<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == MuleTelemetryNames.ActivitySource,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activities.Add
        };
        ActivitySource.AddActivityListener(listener);
        var measurements = Listen(telemetry.Meter);
        var filter = new MuleTelemetryExecutionFilter(telemetry, new FixedTimeProvider());
        var parent = new ActivityContext(ActivityTraceId.CreateRandom(), ActivitySpanId.CreateRandom(), ActivityTraceFlags.Recorded);
        var action = Action(parent);
        var context = Context(action);
        ActivityContext observed = default;

        await filter.ExecuteAsync(context, _ =>
        {
            observed = Activity.Current.Context;
            return ValueTask.CompletedTask;
        }, default);

        var completed = Assert.Single(activities);
        Assert.Equal(parent.TraceId, completed.TraceId);
        Assert.Equal(parent.SpanId, completed.ParentSpanId);
        Assert.Equal(parent.TraceId, observed.TraceId);
        Assert.Equal(ActivityKind.Consumer, completed.Kind);
        Assert.Equal("completed", completed.GetTagItem("mule.outcome"));
        Assert.Equal(action.Id.ToString(), completed.GetTagItem("mule.action.id"));
        Assert.Equal("checkout-42", completed.GetTagItem("mule.correlation_id"));
        Assert.Equal("north", completed.GetTagItem("mule.tenant"));
        Assert.Equal("invoice-42", completed.GetTagItem("mule.resource"));
        Assert.Contains(measurements.Values, value => value.Name == "mule.actions.attempted" && value.Value == 1);
        Assert.Contains(measurements.Values, value => value.Name == "mule.actions.active" && value.Value == 1);
        Assert.Contains(measurements.Values, value => value.Name == "mule.actions.active" && value.Value == -1);
        Assert.Contains(measurements.Values, value => value.Name == "mule.action.duration" && value.Value >= 0);
        Assert.Contains(measurements.Values, value => value.Name == "mule.action.queue_delay" && value.Value == 0);
        measurements.Dispose();
    }

    [Fact]
    public async Task ExecutionReportsDeferralFailureCancellationAndPrivacyOptions()
    {
        var options = Options.Create(new MuleOpenTelemetryOptions
        {
            IncludeCorrelationId = false,
            IncludeTenant = false,
            IncludeResource = false,
            RecordExceptionDetails = false
        });
        using var telemetry = new MuleTelemetryInstrumentation(options);
        var activities = new List<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = _ => true,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activities.Add
        };
        ActivitySource.AddActivityListener(listener);
        var filter = new MuleTelemetryExecutionFilter(telemetry, TimeProvider.System);
        var action = Action(createdOnUtc: DateTimeOffset.UtcNow.AddSeconds(-1));

        var deferred = Context(action);
        await filter.ExecuteAsync(deferred, _ =>
        {
            deferred.DeferUntil(DateTimeOffset.UtcNow.AddMinutes(1), DeferralReason.From("capacity"));
            return ValueTask.CompletedTask;
        }, default);

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await filter.ExecuteAsync(
            Context(action), _ => throw new InvalidOperationException("planned"), default));
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await filter.ExecuteAsync(
            Context(action), _ => throw new OperationCanceledException(cancelled.Token), cancelled.Token));

        Assert.Equal("deferred", activities[0].GetTagItem("mule.outcome"));
        Assert.Equal(ActivityStatusCode.Error, activities[1].Status);
        Assert.Null(activities[1].GetTagItem("exception.type"));
        Assert.Equal("cancelled", activities[2].GetTagItem("mule.outcome"));
        Assert.All(activities, activity => Assert.Null(activity.GetTagItem("mule.correlation_id")));

        var detailed = new MuleTelemetryInstrumentation(Options.Create(new MuleOpenTelemetryOptions()));
        var detailedFilter = new MuleTelemetryExecutionFilter(detailed, TimeProvider.System);
        await Assert.ThrowsAsync<ApplicationException>(async () => await detailedFilter.ExecuteAsync(
            Context(action), _ => throw new ApplicationException("detailed"), default));
        var error = activities[^1];
        Assert.Equal(typeof(ApplicationException).FullName, error.GetTagItem("exception.type"));
        Assert.Equal("detailed", error.GetTagItem("exception.message"));
        Assert.NotNull(error.GetTagItem("exception.stacktrace"));
        detailed.Dispose();
    }

    [Fact]
    public async Task LifecycleEventsProduceTerminalRetryAndReplayMetrics()
    {
        using var telemetry = new MuleTelemetryInstrumentation(Options.Create(new MuleOpenTelemetryOptions()));
        var measurements = Listen(telemetry.Meter);
        var subscriber = new MuleTelemetryLifecycleSubscriber(telemetry);
        foreach (var kind in Enum.GetValues<MuleLifecycleEventKind>())
            await subscriber.OnEventAsync(Event(kind));

        Assert.Contains(measurements.Values, value => value.Name == "mule.actions.enqueued");
        Assert.Contains(measurements.Values, value => value.Name == "mule.actions.attempt_failures");
        Assert.Contains(measurements.Values, value => value.Name == "mule.actions.retries");
        Assert.Contains(measurements.Values, value => value.Name == "mule.actions.completed");
        Assert.Contains(measurements.Values, value => value.Name == "mule.actions.failed");
        Assert.Contains(measurements.Values, value => value.Name == "mule.actions.cancelled");
        Assert.Equal(5, measurements.Values.Count(value => value.Name == "mule.actions.replays"));
        Assert.Contains(measurements.Values, value => value.Tags.Any(tag =>
            tag.Key == "mule.replay.event" && Equals(tag.Value, MuleLifecycleEventKind.ReplayFailed.ToString())));
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await subscriber.OnEventAsync(null));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await subscriber.OnEventAsync(Event(MuleLifecycleEventKind.ActionCreated), new CancellationToken(true)));
        measurements.Dispose();
    }

    [Fact]
    public void TagsParseDurableParentAndHandleMalformedMetadata()
    {
        var parent = new ActivityContext(ActivityTraceId.CreateRandom(), ActivitySpanId.CreateRandom(), ActivityTraceFlags.Recorded, "vendor=one");
        Assert.Equal(parent.TraceId, MuleTelemetryTags.Parent(Action(parent)).TraceId);
        Assert.Equal(default, MuleTelemetryTags.Parent(Action()));
        Assert.Equal(default, MuleTelemetryTags.Parent(Action(metadata: "not-json")));
        Assert.Equal(default, MuleTelemetryTags.Parent(Action(metadata: "null")));
        Assert.Equal(default, MuleTelemetryTags.Parent(Action(metadata: "{}")));
        Assert.Equal(default, MuleTelemetryTags.Parent(Action(metadata:
            JsonSerializer.Serialize(new Dictionary<string, string> { ["traceparent"] = "invalid" }))));

        var options = new MuleOpenTelemetryOptions();
        var defaults = MuleTelemetryTags.For(Action(lane: " ", includeDimensions: false), options);
        Assert.Contains(defaults, item => item.Key == "mule.lane" && Equals(item.Value, MuleSettings.DefaultLane));
        var lifecycle = MuleTelemetryTags.For(Event(MuleLifecycleEventKind.ExecutionStarted) with { Lane = null });
        Assert.Contains(lifecycle, item => item.Key == "mule.lane" && Equals(item.Value, MuleSettings.DefaultLane));
    }

    [Fact]
    public async Task InstrumentationRegistrationNamesAndGuardsAreStable()
    {
        using var fallback = new MuleTelemetryInstrumentation(Options.Create(new MuleOpenTelemetryOptions
        {
            ActivitySourceName = " ",
            MeterName = " "
        }));
        Assert.Equal(MuleTelemetryNames.ActivitySource, fallback.Activities.Name);
        Assert.Equal(MuleTelemetryNames.Meter, fallback.Meter.Name);
        Assert.Throws<ArgumentNullException>(() => new MuleTelemetryInstrumentation(null));
        Assert.Throws<ArgumentNullException>(() => new MuleTelemetryExecutionFilter(null, TimeProvider.System));
        Assert.Throws<ArgumentNullException>(() => new MuleTelemetryExecutionFilter(fallback, null));
        Assert.Throws<ArgumentNullException>(() => new MuleTelemetryLifecycleSubscriber(null));

        var filter = new MuleTelemetryExecutionFilter(fallback, TimeProvider.System);
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await filter.ExecuteAsync(null, _ => ValueTask.CompletedTask, default));
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await filter.ExecuteAsync(Context(Action()), null, default));
        await filter.ExecuteAsync(Context(Action()), _ => ValueTask.CompletedTask, default);
        await Assert.ThrowsAsync<ApplicationException>(async () => await filter.ExecuteAsync(
            Context(Action()), _ => throw new ApplicationException("without listener"), default));
        using (var cancelled = new CancellationTokenSource())
        {
            cancelled.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await filter.ExecuteAsync(
                Context(Action()), _ => throw new OperationCanceledException(cancelled.Token), cancelled.Token));
        }

        var services = new ServiceCollection();
        services.AddMule(mule => mule.UseOpenTelemetry(options => options.MeterName = "Custom.Mule"));
        using var provider = services.BuildServiceProvider();
        Assert.Contains(provider.GetServices<IMuleExecutionFilter>(), item => item is MuleTelemetryExecutionFilter);
        Assert.Contains(provider.GetServices<IMuleLifecycleSubscriber>(), item => item is MuleTelemetryLifecycleSubscriber);
        Assert.Equal("Custom.Mule", provider.GetRequiredService<MuleTelemetryInstrumentation>().Meter.Name);

        var defaults = new ServiceCollection();
        defaults.AddMule(mule => mule.UseOpenTelemetry());
        using var defaultProvider = defaults.BuildServiceProvider();
        Assert.NotNull(defaultProvider.GetRequiredService<MuleTelemetryInstrumentation>());
        Assert.Throws<ArgumentNullException>(() => MuleOpenTelemetryRegistrationExtensions.UseOpenTelemetry(null));
    }

    private static DurableAction Action(
        ActivityContext? parent = null,
        string metadata = null,
        string lane = "payments",
        bool includeDimensions = true,
        DateTimeOffset? createdOnUtc = null)
    {
        var parentMetadata = parent is not { } value ? null : JsonSerializer.Serialize(new Dictionary<string, string>
        {
            ["TraceParent"] = $"00-{value.TraceId}-{value.SpanId}-{(byte)value.TraceFlags:x2}",
            ["TraceState"] = value.TraceState
        });
        return new()
        {
            Id = Ulid.NewUlid(),
            Key = Key,
            Lane = lane,
            Attempts = 2,
            CorrelationId = includeDimensions ? "checkout-42" : null,
            Tenant = includeDimensions ? TenantKey.From("north") : null,
            Resource = includeDimensions ? ResourceKey.From("invoice-42") : null,
            CreatedOnUtc = createdOnUtc ?? DateTimeOffset.UtcNow.AddSeconds(1),
            Metadata = metadata ?? parentMetadata
        };
    }

    private static MuleExecutionFilterContext Context(DurableAction action)
        => new(action, new ServiceCollection().BuildServiceProvider());

    private static MuleLifecycleEvent Event(MuleLifecycleEventKind kind) => new()
    {
        Kind = kind,
        ActionId = Ulid.NewUlid(),
        ActionKey = Key,
        Lane = "payments",
        OccurredOnUtc = DateTimeOffset.UtcNow
    };

    private static MeasurementListener Listen(Meter meter) => new(meter);

    private sealed class MeasurementListener : IDisposable
    {
        private readonly MeterListener _listener = new();
        public List<Measurement> Values { get; } = new();

        public MeasurementListener(Meter meter)
        {
            _listener.InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter == meter) listener.EnableMeasurementEvents(instrument);
            };
            _listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
                Values.Add(new(instrument.Name, value, tags.ToArray())));
            _listener.SetMeasurementEventCallback<double>((instrument, value, tags, _) =>
                Values.Add(new(instrument.Name, value, tags.ToArray())));
            _listener.Start();
        }

        public void Dispose() => _listener.Dispose();
    }

    private sealed record Measurement(string Name, double Value, KeyValuePair<string, object>[] Tags);

    private sealed class FixedTimeProvider : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => DateTimeOffset.UnixEpoch;
    }
}
