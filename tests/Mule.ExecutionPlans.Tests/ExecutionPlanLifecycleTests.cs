namespace Mule.ExecutionPlans.Tests;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Mule.ExecutionPlans;
using Mule.Lifecycle;
using NSubstitute;

public sealed class ExecutionPlanLifecycleTests
{
    [Fact]
    public async Task Hosted_Service_Should_Advance_Signals_And_Recover_On_Timeout()
    {
        var store = Substitute.For<IMuleExecutionPlanStore>();
        var recovered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var advanced = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var recoveries = 0;
        store.GetActivePlanIdsAsync(Arg.Any<CancellationToken>()).Returns(_ =>
        {
            if (Interlocked.Increment(ref recoveries) >= 2) recovered.TrySetResult();
            return ValueTask.FromResult<IReadOnlyCollection<Ulid>>([]);
        });
        store.GetAsync(Arg.Any<Ulid>(), Arg.Any<CancellationToken>()).Returns(_ =>
        {
            advanced.TrySetResult();
            return ValueTask.FromResult<MuleExecutionPlanSnapshot>(null);
        });
        await using var provider = Services(store);
        provider.GetRequiredService<IOptions<MuleExecutionPlansOptions>>().Value.RecoveryInterval = TimeSpan.FromMilliseconds(50);
        var signal = provider.GetRequiredService<MuleExecutionPlanSignal>();
        var service = new MuleExecutionPlanHostedService(
            provider.GetRequiredService<IServiceScopeFactory>(), signal,
            provider.GetRequiredService<IOptions<MuleExecutionPlansOptions>>());
        signal.Pulse(Ulid.NewUlid());
        await service.StartAsync(CancellationToken.None);
        try
        {
            await advanced.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await recovered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        }
        finally
        {
            await service.StopAsync(CancellationToken.None);
            service.Dispose();
        }
    }

    [Fact]
    public async Task Subscriber_Should_Map_Terminal_Events_And_Extract_Error()
    {
        var store = Substitute.For<IMuleExecutionPlanStore>();
        store.ApplyActionStatusAsync(
                Arg.Any<Ulid>(), Arg.Any<MuleExecutionPlanStepStatus>(), Arg.Any<string>(),
                Arg.Any<DateTimeOffset>(), Arg.Any<CancellationToken>())
            .Returns(new MuleExecutionPlanTransition());
        await using var provider = Services(store);
        var subscriber = new MuleExecutionPlanLifecycleSubscriber(provider.GetRequiredService<IServiceScopeFactory>());
        var completed = Ulid.NewUlid();
        var failed = Ulid.NewUlid();
        var cancelled = Ulid.NewUlid();
        var cancelledWithoutError = Ulid.NewUlid();
        var now = DateTimeOffset.UtcNow;

        await subscriber.OnEventAsync(Event(MuleLifecycleEventKind.ActionCompleted, completed, null, now));
        await subscriber.OnEventAsync(Event(MuleLifecycleEventKind.RetriesExhausted, failed, new Failure("boom"), now));
        await subscriber.OnEventAsync(Event(MuleLifecycleEventKind.ActionCancelled, cancelled, new { Value = 1 }, now));
        await subscriber.OnEventAsync(Event(MuleLifecycleEventKind.ActionCancelled, cancelledWithoutError, new Failure(null), now));

        await store.Received().ApplyActionStatusAsync(
            completed, MuleExecutionPlanStepStatus.Completed, null, now, Arg.Any<CancellationToken>());
        await store.Received().ApplyActionStatusAsync(
            failed, MuleExecutionPlanStepStatus.Failed, "boom", now, Arg.Any<CancellationToken>());
        await store.Received().ApplyActionStatusAsync(
            cancelled, MuleExecutionPlanStepStatus.Cancelled, null, now, Arg.Any<CancellationToken>());
        await store.Received().ApplyActionStatusAsync(
            cancelledWithoutError, MuleExecutionPlanStepStatus.Cancelled, null, now, Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Subscriber_Should_Ignore_Unrelated_Or_Empty_Events_And_Validate_Null()
    {
        var store = Substitute.For<IMuleExecutionPlanStore>();
        await using var provider = Services(store);
        var subscriber = new MuleExecutionPlanLifecycleSubscriber(provider.GetRequiredService<IServiceScopeFactory>());

        await Assert.ThrowsAsync<ArgumentNullException>(async () => await subscriber.OnEventAsync(null));
        await subscriber.OnEventAsync(Event(MuleLifecycleEventKind.ActionCreated, Ulid.NewUlid(), null, DateTimeOffset.UtcNow));
        await subscriber.OnEventAsync(Event(MuleLifecycleEventKind.ActionCompleted, Ulid.Empty, new Failure(null), DateTimeOffset.UtcNow));

        await store.DidNotReceive().ApplyActionStatusAsync(
            Arg.Any<Ulid>(), Arg.Any<MuleExecutionPlanStepStatus>(), Arg.Any<string>(),
            Arg.Any<DateTimeOffset>(), Arg.Any<CancellationToken>());
    }

    private static ServiceProvider Services(IMuleExecutionPlanStore store)
    {
        var services = new ServiceCollection();
        services.AddSingleton(store);
        services.AddSingleton(Substitute.For<IMuleClient>());
        services.AddSingleton(Substitute.For<IMuleExecutionStorage>());
        services.AddSingleton(Substitute.For<IMulePayloadPipeline>());
        services.AddSingleton(Substitute.For<IMuleLifecycleObserver>());
        services.AddSingleton(new MuleExecutionPlanSignal());
        services.AddSingleton(Options.Create(new MuleExecutionPlansOptions()));
        services.AddSingleton(TimeProvider.System);
        services.AddScoped<MuleExecutionPlanEngine>();
        return services.BuildServiceProvider();
    }

    private static MuleLifecycleEvent Event(MuleLifecycleEventKind kind, Ulid id, object payload, DateTimeOffset now)
        => new() { Kind = kind, ActionId = id, OccurredOnUtc = now, Payload = payload };

    private sealed record Failure(string Error);
}
