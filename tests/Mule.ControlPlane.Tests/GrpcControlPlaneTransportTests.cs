namespace Mule.ControlPlane.Tests;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Mule.Configuration;
using Mule.ControlPlane.Agent;
using Mule.ControlPlane.Server;
using Mule.ControlPlane.Storage.EntityFrameworkCore;
using Mule.ControlPlane.Transport.Grpc;

public sealed class GrpcControlPlaneTransportTests
{
    [Fact]
    public async Task DuplexTransportIngestsEventsAndDeliversCommands()
    {
        var databaseName = Guid.NewGuid().ToString();
#pragma warning disable ASPDEPR004
        using var server = new TestServer(new WebHostBuilder()
            .ConfigureServices(services =>
            {
                services.AddMuleControlPlane(controlPlane => controlPlane
                    .UseEntityFrameworkCore(options => options.UseInMemoryDatabase(databaseName))
                    .UseGrpcServer());
            })
            .Configure(app =>
            {
                app.UseRouting();
                app.UseEndpoints(endpoints => endpoints.MapMuleControlPlaneGrpc());
            }));
#pragma warning restore ASPDEPR004
        using (var scope = server.Services.CreateScope())
            scope.ServiceProvider.GetRequiredService<ControlPlaneDbContext>().Database.EnsureCreated();

        var identity = new ControlPlaneAgentIdentity
        {
            ServiceId = ServiceId.From("grpc-tests"),
            InstanceId = InstanceId.From("grpc-tests-1"),
            Environment = EnvironmentId.From("integration"),
            ApplicationVersion = "3.0.0",
            Capabilities = ["cancel", "replay"]
        };
        var clientServices = new ServiceCollection();
        clientServices.AddLogging();
        clientServices.AddMule(mule => mule.UseInMemory().UseControlPlaneAgent(options =>
        {
            options.Identity = identity;
            options.JournalPath = Path.Combine(Path.GetTempPath(), Guid.NewGuid() + ".jsonl");
        }, agent => agent.UseGrpcTransport(options =>
        {
            options.Address = new Uri("http://localhost");
            options.ChannelOptions = new global::Grpc.Net.Client.GrpcChannelOptions { HttpHandler = server.CreateHandler() };
        })));
        await using var client = clientServices.BuildServiceProvider();
        var transport = client.GetRequiredService<IControlPlaneTransport>();
        var actionId = Ulid.NewUlid();
        var envelope = new ControlPlaneEventEnvelope
        {
            EventId = Ulid.NewUlid(),
            Agent = identity,
            Sequence = 1,
            Kind = ControlPlaneEventKind.ActionCreated,
            PayloadType = ContractType.From("mule.actioncreated.v1"),
            OccurredOnUtc = DateTimeOffset.UtcNow,
            ActionId = actionId,
            ActionKey = ActionKey.From("grpc.action"),
            Lane = "grpc"
        };

        var acknowledgement = await transport.SendEventsAsync(identity, [envelope]);
        Assert.Equal(1, acknowledgement.ContiguousSequence);
        await transport.SendHeartbeatAsync(new ControlPlaneHeartbeat
        {
            Agent = identity,
            SentOnUtc = DateTimeOffset.UtcNow,
            PendingJournalEntries = 3,
            OldestJournalEntryOnUtc = DateTimeOffset.UtcNow.AddMinutes(-1)
        });
        using (var scope = server.Services.CreateScope())
        {
            var action = await scope.ServiceProvider.GetRequiredService<IControlPlaneQueryService>().GetActionAsync(actionId);
            Assert.Equal(DurableActionStatus.Pending, action.Status);
        }
        var agent = await WaitForAgentAsync(server.Services, identity.InstanceId, 3, TimeSpan.FromSeconds(5));
        Assert.Equal(3, agent.PendingJournalEntries);

        var command = new ControlPlaneCommandEnvelope
        {
            CommandId = Ulid.NewUlid(),
            Kind = ControlPlaneCommandKind.CancelAction,
            ServiceId = identity.ServiceId,
            Environment = identity.Environment,
            PayloadType = ContractType.From("mule.cancel-action.v1"),
            CreatedOnUtc = DateTimeOffset.UtcNow
        };
        using (var scope = server.Services.CreateScope())
            await scope.ServiceProvider.GetRequiredService<IControlPlaneCommandService>().ScheduleAsync(command);

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await using var commands = transport.ReadCommandsAsync(identity, timeout.Token).GetAsyncEnumerator(timeout.Token);
        Assert.True(await commands.MoveNextAsync());
        Assert.Equal(command.CommandId, commands.Current.CommandId);
        var dispatchToken = commands.Current.DispatchToken;
        Assert.NotEqual(Ulid.Empty, dispatchToken);

        await transport.SendCommandResultAsync(new ControlPlaneCommandResult
        {
            CommandId = command.CommandId,
            Agent = identity,
            Status = ControlPlaneCommandStatus.Completed,
            OccurredOnUtc = DateTimeOffset.UtcNow,
            Message = "done",
            DispatchToken = dispatchToken
        }, timeout.Token);
        var result = await WaitForResultAsync(server.Services, command.CommandId, TimeSpan.FromSeconds(5));
        Assert.Equal(ControlPlaneCommandStatus.Completed, result.Status);
    }

    private static async Task<ControlPlaneCommandResult> WaitForResultAsync(
        IServiceProvider services,
        Ulid commandId,
        TimeSpan timeout)
    {
        var deadline = DateTimeOffset.UtcNow.Add(timeout);
        while (DateTimeOffset.UtcNow < deadline)
        {
            using var scope = services.CreateScope();
            var result = await scope.ServiceProvider.GetRequiredService<IControlPlaneCommandService>().GetResultAsync(commandId);
            if (result != null) return result;
            await Task.Delay(25);
        }
        throw new TimeoutException($"Command {commandId} did not produce a result.");
    }

    private static async Task<ControlPlaneAgentSummary> WaitForAgentAsync(
        IServiceProvider services,
        InstanceId instanceId,
        int pendingEntries,
        TimeSpan timeout)
    {
        var deadline = DateTimeOffset.UtcNow.Add(timeout);
        while (DateTimeOffset.UtcNow < deadline)
        {
            using var scope = services.CreateScope();
            var agent = (await scope.ServiceProvider.GetRequiredService<IControlPlaneQueryService>().GetAgentsAsync())
                .SingleOrDefault(value => value.InstanceId == instanceId && value.PendingJournalEntries == pendingEntries);
            if (agent != null) return agent;
            await Task.Delay(25);
        }
        throw new TimeoutException($"Agent {instanceId} did not report {pendingEntries} pending journal entries.");
    }
}
