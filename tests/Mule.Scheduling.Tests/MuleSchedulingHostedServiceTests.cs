namespace Mule.Scheduling.Tests;

using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Mule.Configuration;
using Mule.Scheduling;

public sealed class MuleSchedulingHostedServiceTests
{
    [Fact]
    public async Task PollingModeRecoversFromAMaterializationFailureAndRunsCleanup()
    {
        var client = new RecordingClient { FailuresRemaining = 1 };
        await using var provider = BuildProvider(MuleSchedulingMode.Polling, client);
        await using (var scope = provider.CreateAsyncScope())
        {
            await scope.ServiceProvider.GetRequiredService<IMuleTaskScheduler>().EnqueueAsync<HostedTask>(
                MuleTaskName.From("hosted.polling"), new MuleTaskEnqueueOptions());
            await scope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>().UpsertScheduleAsync(new MuleSchedule
            {
                Name = MuleTaskName.From("hosted.due"),
                TaskKey = HostedTask.Key,
                Cron = "* * * * *",
                NextOccurrenceOnUtc = DateTimeOffset.UtcNow.AddMinutes(-1),
                CreatedOnUtc = DateTimeOffset.UtcNow.AddMinutes(-2),
                UpdatedOnUtc = DateTimeOffset.UtcNow.AddMinutes(-2)
            });
        }
        var service = ActivatorUtilities.CreateInstance<MuleSchedulingHostedService>(provider);

        await service.StartAsync(default);
        await client.Succeeded.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await Task.Delay(30);
        await service.StopAsync(default);

        Assert.True(client.Attempts >= 2);
    }

    [Fact]
    public async Task ScheduledModeWakesWhenNewWorkIsEnqueued()
    {
        var client = new RecordingClient();
        await using var provider = BuildProvider(MuleSchedulingMode.Scheduled, client);
        var service = ActivatorUtilities.CreateInstance<MuleSchedulingHostedService>(provider);
        await service.StartAsync(default);

        await using (var scope = provider.CreateAsyncScope())
        {
            await scope.ServiceProvider.GetRequiredService<IMuleTaskScheduler>().EnqueueAsync<HostedTask>(
                MuleTaskName.From("hosted.scheduled"), new MuleTaskEnqueueOptions());
        }

        await client.Succeeded.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await service.StopAsync(default);
        Assert.Equal(1, client.Enqueued);
    }

    [Fact]
    public async Task SignalSupportsIndefiniteDueAndImmediateWaits()
    {
        var signal = new MuleSchedulingSignal();
        var indefinite = signal.WaitAsync(null, TimeProvider.System, default).AsTask();
        signal.Signal();
        await indefinite.WaitAsync(TimeSpan.FromSeconds(1));

        await signal.WaitAsync(DateTimeOffset.UtcNow.AddMilliseconds(-1), TimeProvider.System, default);
        var timed = signal.WaitAsync(DateTimeOffset.UtcNow.AddMilliseconds(20), TimeProvider.System, default).AsTask();
        await timed.WaitAsync(TimeSpan.FromSeconds(1));

        var signaled = signal.WaitAsync(DateTimeOffset.UtcNow.AddMinutes(1), TimeProvider.System, default).AsTask();
        signal.Signal();
        await signaled.WaitAsync(TimeSpan.FromSeconds(1));
    }

    [Fact]
    public void HostedServiceValidatesConstructorDependencies()
    {
        var client = new RecordingClient();
        using var provider = BuildProvider(MuleSchedulingMode.Scheduled, client);
        var coordinator = provider.GetRequiredService<MuleSchedulingCoordinator>();
        var signal = provider.GetRequiredService<MuleSchedulingSignal>();
        var options = provider.GetRequiredService<IOptions<MuleSchedulingSettings>>();
        var time = provider.GetRequiredService<TimeProvider>();
        var logger = provider.GetRequiredService<ILogger<MuleSchedulingHostedService>>();

        Assert.Throws<ArgumentNullException>(() => new MuleSchedulingHostedService(null, signal, options, time, logger));
        Assert.Throws<ArgumentNullException>(() => new MuleSchedulingHostedService(coordinator, null, options, time, logger));
        Assert.Throws<ArgumentNullException>(() => new MuleSchedulingHostedService(coordinator, signal, null, time, logger));
        Assert.Throws<ArgumentNullException>(() => new MuleSchedulingHostedService(coordinator, signal, options, null, logger));
        Assert.Throws<ArgumentNullException>(() => new MuleSchedulingHostedService(coordinator, signal, options, time, null));

        var fallbackOptions = Options.Create(new MuleSchedulingSettings
        {
            PollingInterval = TimeSpan.Zero,
            CleanupInterval = TimeSpan.Zero,
            MaterializationRetryDelay = TimeSpan.Zero
        });
        var fallback = new MuleSchedulingHostedService(coordinator, signal, fallbackOptions, time, logger);
        Assert.Equal(TimeSpan.FromMinutes(1), InvokeInterval(fallback, "GetPollingInterval"));
        Assert.Equal(TimeSpan.FromHours(1), InvokeInterval(fallback, "GetCleanupInterval"));
        Assert.Equal(TimeSpan.FromSeconds(5), InvokeInterval(fallback, "GetRetryDelay"));
    }

    [Fact]
    public void ScheduledWakeUpUsesTheEarliestAvailableDeadline()
    {
        var cleanup = DateTimeOffset.UtcNow.AddHours(1);

        Assert.Equal(cleanup, MuleSchedulingHostedService.GetWakeUpOnUtc(null, cleanup));
        Assert.Equal(cleanup, MuleSchedulingHostedService.GetWakeUpOnUtc(cleanup.AddHours(1), cleanup));
        Assert.Equal(cleanup.AddMinutes(-1), MuleSchedulingHostedService.GetWakeUpOnUtc(
            cleanup.AddMinutes(-1), cleanup));
    }

    private static TimeSpan InvokeInterval(MuleSchedulingHostedService service, string name)
        => (TimeSpan)typeof(MuleSchedulingHostedService)
            .GetMethod(name, BindingFlags.Instance | BindingFlags.NonPublic)!
            .Invoke(service, null)!;

    private static ServiceProvider BuildProvider(MuleSchedulingMode mode, RecordingClient client)
    {
        var services = new ServiceCollection();
        services.AddSingleton<ILogger<MuleSchedulingHostedService>>(
            NullLogger<MuleSchedulingHostedService>.Instance);
        services.AddMule(mule => mule.UseScheduling(scheduling => scheduling
            .Configure(settings =>
            {
                settings.Mode = mode;
                settings.PollingInterval = TimeSpan.FromMilliseconds(5);
                settings.CleanupInterval = TimeSpan.FromMilliseconds(5);
                settings.MaterializationRetryDelay = TimeSpan.FromMilliseconds(5);
                settings.CompletedOccurrenceRetention = TimeSpan.FromMilliseconds(1);
                settings.ScheduleBatchSize = 1;
                settings.OccurrenceBatchSize = 1;
            })
            .AddTask<HostedTask>()));
        services.RemoveAll<IMuleClient>();
        services.AddSingleton<IMuleClient>(client);
        return services.BuildServiceProvider();
    }

    private sealed class HostedTask : IMuleTask
    {
        public static MuleTaskKey Key => MuleTaskKey.From("tests.hosted-task.v1");
        public ValueTask ExecuteAsync(MuleTaskContext context, CancellationToken cancellationToken)
            => ValueTask.CompletedTask;
    }

    private sealed class RecordingClient : IMuleClient
    {
        public TaskCompletionSource Succeeded { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int FailuresRemaining { get; set; }
        public int Attempts { get; private set; }
        public int Enqueued { get; private set; }

        public ValueTask<Ulid> EnqueueAsync<TPayload>(
            ActionKey key,
            TPayload payload,
            CancellationToken cancellationToken = default)
            => ValueTask.FromResult(Ulid.NewUlid());

        public ValueTask<Ulid> EnqueueAsync<TPayload>(
            ActionKey key,
            TPayload payload,
            Action<EnqueueOptions> configure,
            CancellationToken cancellationToken = default)
            => ValueTask.FromResult(Ulid.NewUlid());

        public ValueTask<IReadOnlyCollection<Ulid>> EnqueueManyAsync(
            IEnumerable<MuleIntent> intents,
            CancellationToken cancellationToken = default)
        {
            var batch = intents.ToArray();
            Attempts++;
            if (FailuresRemaining-- > 0)
                throw new InvalidOperationException("expected materialization failure");
            Enqueued += batch.Length;
            Succeeded.TrySetResult();
            return ValueTask.FromResult<IReadOnlyCollection<Ulid>>(batch.Select(_ => Ulid.NewUlid()).ToArray());
        }
    }
}
