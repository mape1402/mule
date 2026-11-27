namespace Mule.Scheduling.Tests;

using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Mule.Scheduling;
using NSubstitute;

public sealed class SchedulingGuardTests
{
    [Fact]
    public void SchedulerRequiresEveryCoreDependency()
    {
        var storage = new InMemoryMuleSchedulingStorage();
        var registry = new MuleTaskRegistry();
        var serializer = new JsonMuleSerializer();
        var signal = new MuleSchedulingSignal();
        var time = TimeProvider.System;

        Assert.Throws<ArgumentNullException>(() => new MuleTaskScheduler(null, registry, serializer, signal, time));
        Assert.Throws<ArgumentNullException>(() => new MuleTaskScheduler(storage, null, serializer, signal, time));
        Assert.Throws<ArgumentNullException>(() => new MuleTaskScheduler(storage, registry, null, signal, time));
        Assert.Throws<ArgumentNullException>(() => new MuleTaskScheduler(storage, registry, serializer, null, time));
        Assert.Throws<ArgumentNullException>(() => new MuleTaskScheduler(storage, registry, serializer, signal, null));
        Assert.NotNull(new MuleTaskScheduler(storage, registry, serializer, signal, time));
        Assert.NotNull(new MuleTaskScheduler(storage, registry, serializer, signal, time, [new NullObserver()]));
    }

    [Fact]
    public void ScheduleManagerRequiresEveryCoreDependency()
    {
        var storage = new InMemoryMuleSchedulingStorage();
        var signal = new MuleSchedulingSignal();
        var time = TimeProvider.System;

        Assert.Throws<ArgumentNullException>(() => new MuleScheduleManager(null, signal, time));
        Assert.Throws<ArgumentNullException>(() => new MuleScheduleManager(storage, null, time));
        Assert.Throws<ArgumentNullException>(() => new MuleScheduleManager(storage, signal, null));
        Assert.NotNull(new MuleScheduleManager(storage, signal, time));
    }

    [Fact]
    public void CoordinatorRequiresEveryCoreDependency()
    {
        using var provider = new ServiceCollection().BuildServiceProvider();
        var scopeFactory = provider.GetRequiredService<IServiceScopeFactory>();
        var settings = Options.Create(new MuleSchedulingSettings());
        var time = TimeProvider.System;

        Assert.Throws<ArgumentNullException>(() => new MuleSchedulingCoordinator(null, settings, time));
        Assert.Throws<ArgumentNullException>(() => new MuleSchedulingCoordinator(scopeFactory, null, time));
        Assert.Throws<ArgumentNullException>(() => new MuleSchedulingCoordinator(scopeFactory, settings, null));
        Assert.NotNull(new MuleSchedulingCoordinator(scopeFactory, settings, time));
        Assert.NotNull(new MuleSchedulingCoordinator(scopeFactory, settings, time, [new NullObserver()]));
    }

    [Fact]
    public void InternalActionRequiresEveryCoreDependency()
    {
        var storage = new InMemoryMuleSchedulingStorage();
        var registry = new MuleTaskRegistry();
        var settings = Options.Create(new MuleSettings());
        var time = TimeProvider.System;

        Assert.Throws<ArgumentNullException>(() => new MuleScheduledTaskAction(null, registry, settings, time));
        Assert.Throws<ArgumentNullException>(() => new MuleScheduledTaskAction(storage, null, settings, time));
        Assert.Throws<ArgumentNullException>(() => new MuleScheduledTaskAction(storage, registry, null, time));
        Assert.Throws<ArgumentNullException>(() => new MuleScheduledTaskAction(storage, registry, settings, null));
        Assert.NotNull(new MuleScheduledTaskAction(storage, registry, settings, time, [new NullObserver()]));
    }

    [Fact]
    public void BuilderRequiresServicesAndRegistry()
    {
        var services = new ServiceCollection();
        var registry = new MuleTaskRegistry();

        Assert.Throws<ArgumentNullException>(() => new MuleSchedulingBuilder(null, registry));
        Assert.Throws<ArgumentNullException>(() => new MuleSchedulingBuilder(services, null));
    }

    [Fact]
    public void InternalActionResolvesRetryCompatibilityInPriorityOrder()
    {
        var settings = new MuleSettings { MaxAttempts = 3 };
        settings.Lanes["billing"] = new MuleLaneSettings
        {
            MaxAttempts = 5,
            RetryPolicy = new MuleRetryPolicy { MaxAttempts = 7 }
        };
        var action = CreateAction(settings);

        Assert.Equal(7, GetMaximumAttempts(action, "billing"));
        settings.Lanes["billing"].RetryPolicy = null;
        Assert.Equal(5, GetMaximumAttempts(action, "billing"));
        settings.Lanes["billing"].MaxAttempts = 0;
        settings.RetryPolicy = new MuleRetryPolicy { MaxAttempts = 4 };
        Assert.Equal(4, GetMaximumAttempts(action, "billing"));
        settings.RetryPolicy = null;
        Assert.Equal(3, GetMaximumAttempts(action, "missing"));
        settings.MaxAttempts = 0;
        Assert.Equal(1, GetMaximumAttempts(action, "missing"));
    }

    [Fact]
    public async Task InternalActionIgnoresAMissingOccurrenceDuringNotification()
    {
        var storage = Substitute.For<IMuleSchedulingStorage>();
        storage.FindOccurrenceAsync(Arg.Any<Ulid>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult<MuleTaskOccurrence>(null));
        var action = new MuleScheduledTaskAction(
            storage,
            new MuleTaskRegistry(),
            Options.Create(new MuleSettings()),
            TimeProvider.System);
        using var services = new ServiceCollection().BuildServiceProvider();
        var durable = new DurableAction
        {
            Id = Ulid.NewUlid(),
            Key = MuleScheduledTaskAction.Key,
            Lane = MuleSettings.DefaultLane,
            Status = DurableActionStatus.Locked,
            CreatedOnUtc = DateTimeOffset.UtcNow
        };
        var invocation = new MuleScheduledTaskInvocation(
            Ulid.NewUlid(), "missing-occurrence", "missing-task.v1", null, DateTimeOffset.UtcNow);

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await action.ExecuteAsync(
            new MuleActionContext<MuleScheduledTaskInvocation>(durable, services, invocation), default));
    }

    private static MuleScheduledTaskAction CreateAction(MuleSettings settings)
        => new(
            new InMemoryMuleSchedulingStorage(),
            new MuleTaskRegistry(),
            Options.Create(settings),
            TimeProvider.System);

    private static int GetMaximumAttempts(MuleScheduledTaskAction action, string lane)
        => (int)typeof(MuleScheduledTaskAction)
            .GetMethod("GetMaximumAttempts", BindingFlags.Instance | BindingFlags.NonPublic)!
            .Invoke(action, [lane])!;

    private sealed class NullObserver : IMuleSchedulingObserver
    {
        public ValueTask OnEventAsync(MuleSchedulingEvent schedulingEvent, CancellationToken cancellationToken = default)
            => ValueTask.CompletedTask;
    }
}
