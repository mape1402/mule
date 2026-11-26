namespace Mule.ControlPlane.Tests;

using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Mule.Configuration;
using Mule.ControlPlane.Agent;
using Mule.ControlPlane.Server;
using Mule.ControlPlane.Storage.EntityFrameworkCore;

public sealed class ControlPlaneAgentTests
{
    [Fact]
    public async Task FileJournalSurvivesRestartAndAdvancesSequence()
    {
        var directory = Path.Combine(Path.GetTempPath(), "mule-control-plane-tests", Guid.NewGuid().ToString());
        var path = Path.Combine(directory, "journal.jsonl");
        var options = Options.Create(new MuleControlPlaneAgentOptions { JournalPath = path, Identity = Identity() });
        try
        {
            var first = new FileControlPlaneJournal(options);
            var persisted = await first.AppendAsync(Event(Identity(), Ulid.NewUlid(), 0, ControlPlaneEventKind.ActionCreated));
            Assert.Equal(1, persisted.Sequence);

            var restarted = new FileControlPlaneJournal(options);
            var pending = await restarted.ReadPendingAsync(10);
            Assert.Single(pending);
            await restarted.AcknowledgeAsync(new ControlPlaneEventAck { ContiguousSequence = 1, AcceptedEventIds = [persisted.EventId] });

            var afterAck = new FileControlPlaneJournal(options);
            Assert.Empty(await afterAck.ReadPendingAsync(10));
            var second = await afterAck.AppendAsync(Event(Identity(), Ulid.NewUlid(), 0, ControlPlaneEventKind.ActionCreated));
            Assert.Equal(2, second.Sequence);
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }

    [Fact]
    public async Task LocalAgentPublishesRealMuleLifecycleIntoServerProjection()
    {
        var directory = Path.Combine(Path.GetTempPath(), "mule-control-plane-tests", Guid.NewGuid().ToString());
        var databaseName = Guid.NewGuid().ToString();
        var identity = Identity();
        var key = ActionKey.From("testing.complete");
        using var host = new HostBuilder().ConfigureServices(services =>
        {
            services.AddMuleControlPlane(controlPlane => controlPlane.UseEntityFrameworkCore(
                options => options.UseInMemoryDatabase(databaseName)));
            services.AddSingleton<TestActionService>();
            services.AddMule(mule => mule
                .UseInMemory()
                .UseCleanup(MuleCleanupMode.Disabled)
                .For<TestActionService, TestPayload>(key, (service, context, cancellationToken) => service.Execute(context, cancellationToken))
                .UseControlPlaneAgent(options =>
                {
                    options.Identity = identity;
                    options.JournalPath = Path.Combine(directory, "journal.jsonl");
                    options.DispatchInterval = TimeSpan.FromMilliseconds(20);
                    options.HeartbeatInterval = TimeSpan.FromMilliseconds(50);
                }, agent => agent.UseLocalTransport()));
        }).Build();

        try
        {
            using (var scope = host.Services.CreateScope())
                scope.ServiceProvider.GetRequiredService<ControlPlaneDbContext>().Database.EnsureCreated();
            await host.StartAsync();
            await Task.Delay(100);
            Ulid actionId;
            using (var scope = host.Services.CreateScope())
                actionId = await scope.ServiceProvider.GetRequiredService<IMuleClient>().EnqueueAsync(key, new TestPayload("ready"));

            var action = await WaitForActionAsync(host.Services, actionId, DurableActionStatus.Completed, TimeSpan.FromSeconds(10));
            Assert.Equal(DurableActionStatus.Completed, action.Status);
            using var queryScope = host.Services.CreateScope();
            var events = await queryScope.ServiceProvider.GetRequiredService<IControlPlaneQueryService>().GetActionEventsAsync(actionId);
            Assert.Contains(events, x => x.Kind == ControlPlaneEventKind.ActionCreated);
            Assert.Contains(events, x => x.Kind == ControlPlaneEventKind.ActionCompleted);
        }
        finally
        {
            await host.StopAsync();
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }

    [Fact]
    public async Task LocalCommandCancelsPendingActionEndToEnd()
    {
        var directory = Path.Combine(Path.GetTempPath(), "mule-control-plane-tests", Guid.NewGuid().ToString());
        var databaseName = Guid.NewGuid().ToString();
        var identity = Identity();
        var key = ActionKey.From("testing.cancel");
        using var host = new HostBuilder().ConfigureServices(services =>
        {
            services.AddMuleControlPlane(controlPlane => controlPlane.UseEntityFrameworkCore(
                options => options.UseInMemoryDatabase(databaseName)));
            services.AddSingleton<TestActionService>();
            services.AddMule(mule => mule
                .UseInMemory()
                .Configure(settings =>
                {
                    settings.ImmediateDispatch = false;
                    settings.DispatchInterval = TimeSpan.FromHours(1);
                    settings.CleanupMode = MuleCleanupMode.Disabled;
                })
                .For<TestActionService, TestPayload>(key, (service, context, cancellationToken) => service.Execute(context, cancellationToken))
                .UseControlPlaneAgent(options =>
                {
                    options.Identity = identity;
                    options.JournalPath = Path.Combine(directory, "journal.jsonl");
                    options.DispatchInterval = TimeSpan.FromMilliseconds(20);
                }, agent => agent.UseLocalTransport()));

            // This scenario verifies command routing and cancellation while the action is pending.
            var dispatcher = services.Single(descriptor =>
                descriptor.ServiceType == typeof(IHostedService)
                && descriptor.ImplementationType?.FullName == "Mule.Dispatching.MuleDispatcherHostedService");
            services.Remove(dispatcher);
        }).Build();

        try
        {
            using (var scope = host.Services.CreateScope())
                scope.ServiceProvider.GetRequiredService<ControlPlaneDbContext>().Database.EnsureCreated();
            await host.StartAsync();
            await Task.Delay(100);
            Ulid actionId;
            using (var scope = host.Services.CreateScope())
                actionId = await scope.ServiceProvider.GetRequiredService<IMuleClient>().EnqueueAsync(key, new TestPayload("cancel"));

            var command = new ControlPlaneCommandEnvelope
            {
                CommandId = Ulid.NewUlid(),
                Kind = ControlPlaneCommandKind.CancelAction,
                ServiceId = identity.ServiceId,
                Environment = identity.Environment,
                PayloadType = ContractType.From("mule.cancel-action.v1"),
                Payload = JsonSerializer.SerializeToUtf8Bytes(new CancelActionCommand(actionId)),
                CreatedOnUtc = DateTimeOffset.UtcNow,
                RequestedBy = "test"
            };
            using (var scope = host.Services.CreateScope())
                await scope.ServiceProvider.GetRequiredService<IControlPlaneCommandService>().ScheduleAsync(command);

            var result = await WaitForCommandAsync(host.Services, command.CommandId, TimeSpan.FromSeconds(10));
            Assert.Equal(ControlPlaneCommandStatus.Completed, result.Status);
            using var muleScope = host.Services.CreateScope();
            var inMemory = muleScope.ServiceProvider.GetRequiredService<Mule.InMemory.IInMemoryMule>();
            Assert.Equal(DurableActionStatus.Cancelled, inMemory.Actions.Single(x => x.Id == actionId).Status);
        }
        finally
        {
            await host.StopAsync();
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }

    [Fact]
    public async Task LocalAgentExecutesARegisteredCustomCommandHandler()
    {
        var directory = Path.Combine(Path.GetTempPath(), "mule-control-plane-tests", Guid.NewGuid().ToString());
        var databaseName = Guid.NewGuid().ToString();
        var identity = Identity();
        using var host = new HostBuilder().ConfigureServices(services =>
        {
            services.AddMuleControlPlane(controlPlane => controlPlane.UseEntityFrameworkCore(
                options => options.UseInMemoryDatabase(databaseName)));
            services.AddSingleton<CustomCommandRecorder>();
            services.AddMule(mule => mule.UseInMemory().UseControlPlaneAgent(options =>
            {
                options.Identity = identity;
                options.JournalPath = Path.Combine(directory, "journal.jsonl");
                options.DispatchInterval = TimeSpan.FromMilliseconds(20);
            }, agent => agent.UseLocalTransport().AddCommandHandler<CustomCommandHandler>()));
        }).Build();

        try
        {
            using (var scope = host.Services.CreateScope())
                scope.ServiceProvider.GetRequiredService<ControlPlaneDbContext>().Database.EnsureCreated();
            await host.StartAsync();
            var command = new ControlPlaneCommandEnvelope
            {
                CommandId = Ulid.NewUlid(),
                Kind = (ControlPlaneCommandKind)42,
                ServiceId = identity.ServiceId,
                Environment = identity.Environment,
                PayloadType = ContractType.From("sample.refresh-cache.v1"),
                Payload = "refresh"u8.ToArray(),
                CreatedOnUtc = DateTimeOffset.UtcNow
            };
            using (var scope = host.Services.CreateScope())
                await scope.ServiceProvider.GetRequiredService<IControlPlaneCommandService>().ScheduleAsync(command);

            var result = await WaitForCommandAsync(host.Services, command.CommandId, TimeSpan.FromSeconds(10));
            Assert.Equal(ControlPlaneCommandStatus.Completed, result.Status);
            Assert.Equal("custom command completed", result.Message);
            Assert.Equal(1, host.Services.GetRequiredService<CustomCommandRecorder>().Executions);
        }
        finally
        {
            await host.StopAsync();
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }

    private static async Task<ControlPlaneActionSummary> WaitForActionAsync(
        IServiceProvider services,
        Ulid actionId,
        DurableActionStatus status,
        TimeSpan timeout)
    {
        var deadline = DateTimeOffset.UtcNow.Add(timeout);
        while (DateTimeOffset.UtcNow < deadline)
        {
            using var scope = services.CreateScope();
            var action = await scope.ServiceProvider.GetRequiredService<IControlPlaneQueryService>().GetActionAsync(actionId);
            if (action?.Status == status) return action;
            await Task.Delay(25);
        }
        throw new TimeoutException($"Action {actionId} did not reach {status}.");
    }

    private static async Task<ControlPlaneCommandResult> WaitForCommandAsync(IServiceProvider services, Ulid commandId, TimeSpan timeout)
    {
        var deadline = DateTimeOffset.UtcNow.Add(timeout);
        while (DateTimeOffset.UtcNow < deadline)
        {
            using var scope = services.CreateScope();
            var result = await scope.ServiceProvider.GetRequiredService<IControlPlaneCommandService>().GetResultAsync(commandId);
            if (result != null) return result;
            await Task.Delay(25);
        }
        throw new TimeoutException($"Command {commandId} did not complete.");
    }

    private static ControlPlaneAgentIdentity Identity() => new()
    {
        ServiceId = ServiceId.From("agent-tests"),
        InstanceId = InstanceId.From("agent-tests-1"),
        Environment = EnvironmentId.From("integration"),
        ApplicationVersion = "1.0.0"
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
            PayloadType = ContractType.From("mule.test.v1"),
            OccurredOnUtc = DateTimeOffset.UtcNow,
            ActionId = actionId,
            ActionKey = ActionKey.From("testing.action"),
            Lane = MuleSettings.DefaultLane
        };

    public sealed record TestPayload(string Value);

    public sealed class TestActionService
    {
        public ValueTask Execute(MuleActionContext<TestPayload> context, CancellationToken cancellationToken)
        {
            Assert.False(string.IsNullOrWhiteSpace(context.Payload.Value));
            return ValueTask.CompletedTask;
        }
    }

    public sealed class CustomCommandRecorder
    {
        public int Executions;
    }

    public sealed class CustomCommandHandler(CustomCommandRecorder recorder) : IControlPlaneCommandHandler
    {
        public ControlPlaneCommandKind Kind => (ControlPlaneCommandKind)42;

        public ValueTask<ControlPlaneCommandExecutionResult> ExecuteAsync(
            ControlPlaneCommandEnvelope command,
            CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref recorder.Executions);
            return ValueTask.FromResult(ControlPlaneCommandExecutionResult.Completed("custom command completed"));
        }
    }
}
