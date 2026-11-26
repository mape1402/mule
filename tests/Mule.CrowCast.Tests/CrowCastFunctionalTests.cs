namespace Mule.CrowCast.Tests;

using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using global::CrowCast;
using global::CrowCast.Akka.DependencyInjection;
using global::CrowCast.Backends;
using global::CrowCast.DependencyInjection;
using global::CrowCast.Membership;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Mule.EntityFrameworkCore;

public sealed class CrowCastFunctionalTests
{
    [Fact(Timeout = 60_000)]
    [Trait("Category", "Functional")]
    public async Task Saturated_Replica_Should_Notify_Peer_And_Complete_Shared_Work()
    {
        var databasePath = Path.Combine(Path.GetTempPath(), $"mule-crowcast-test-{Guid.NewGuid():N}.db");
        var connectionString = $"Data Source={databasePath};Pooling=False";
        var seedPort = GetFreePort();
        var replicaPort = GetFreePort();
        var clusterName = $"mule-test-{Guid.NewGuid():N}";
        var recorder = new FunctionalCompletionRecorder();
        var seedRuntime = new FunctionalReplicaRuntime("replica-a", blockActions: true);
        var replicaRuntime = new FunctionalReplicaRuntime("replica-b", blockActions: false);
        var seed = BuildReplica(seedRuntime, seedPort, seedPort, clusterName, connectionString, recorder);
        var replica = BuildReplica(replicaRuntime, replicaPort, seedPort, clusterName, connectionString, recorder);

        try
        {
            await EnsureDatabaseAsync(seed);
            await seed.StartAsync();
            await replica.StartAsync();
            await WaitForClusterAsync(seed, replica);

            IReadOnlyCollection<Ulid> ids;
            using (var scope = seed.Services.CreateScope())
            {
                var mule = scope.ServiceProvider.GetRequiredService<IMuleClient>();
                ids = await mule.EnqueueManyAsync(
                    Enumerable.Range(1, 8)
                        .Select(index => MuleIntent.For(
                            FunctionalActions.ProcessOrder,
                            new FunctionalOrder($"order-{index:00}")))
                        .ToArray());
            }

            await recorder.WaitForReplicaAsync("replica-b", minimum: 1, TimeSpan.FromSeconds(20));
            seedRuntime.Release();
            await recorder.WaitForTotalAsync(ids.Count, TimeSpan.FromSeconds(20));

            var completed = await WaitForCompletedAsync(seed, ids.Count, TimeSpan.FromSeconds(10));

            Assert.Equal(ids.Count, completed);
            Assert.Equal(ids.Count, recorder.UniqueActionCount);
            Assert.True(recorder.Count("replica-b") >= 1);
        }
        finally
        {
            seedRuntime.Release();
            await replica.StopAsync();
            await seed.StopAsync();
            replica.Dispose();
            seed.Dispose();
            SqliteConnection.ClearAllPools();
            if (File.Exists(databasePath))
                File.Delete(databasePath);
        }
    }

    private static IHost BuildReplica(
        FunctionalReplicaRuntime runtime,
        int port,
        int seedNodePort,
        string clusterName,
        string connectionString,
        FunctionalCompletionRecorder recorder)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Services.AddSingleton(runtime);
        builder.Services.AddSingleton(recorder);
        builder.Services.AddDbContext<MuleDbContext>(options => options.UseSqlite(connectionString));

        var crowCast = builder.Services.AddCrowCast(options =>
        {
            options.ClusterName = clusterName;
            options.ExchangeInterval = TimeSpan.FromMilliseconds(250);
            options.SuspectAfter = TimeSpan.FromSeconds(3);
            options.DeadAfter = TimeSpan.FromSeconds(6);
            options.Metadata["replica"] = runtime.Name;
        });
        crowCast.UseAkka(options =>
        {
            options.HostName = IPAddress.Loopback.ToString();
            options.Port = port;
            options.StartupTimeout = TimeSpan.FromSeconds(15);
            options.ShutdownTimeout = TimeSpan.FromSeconds(10);
        });
        crowCast.UseStaticNodeDiscovery(new CrowCastEndpoint(IPAddress.Loopback.ToString(), seedNodePort));

        builder.Services.AddMule(mule => mule
            .UseEntityFrameworkCore<MuleDbContext>()
            .UseCrowCast(crowCast, options =>
            {
                options.StorageNamespace = clusterName;
                options.BatchWindow = TimeSpan.FromMilliseconds(5);
                options.BatchSize = 64;
            })
            .Configure(settings =>
            {
                settings.DispatchQueueCapacity = 1;
                settings.ExecutionQueueCapacity = 1;
                settings.WorkerCount = 1;
                settings.MaxDegreeOfParallelism = 1;
                settings.DispatchBatchSize = 8;
                settings.DrainUntilEmpty = true;
                settings.CleanupMode = MuleCleanupMode.Disabled;
            })
            .AddActionsFromAssemblyContaining<FunctionalOrderAction>());

        return builder.Build();
    }

    private static async Task EnsureDatabaseAsync(IHost host)
    {
        using var scope = host.Services.CreateScope();
        await scope.ServiceProvider.GetRequiredService<MuleDbContext>().Database.EnsureCreatedAsync();
    }

    private static async Task WaitForClusterAsync(IHost first, IHost second)
    {
        var firstCrowCast = first.Services.GetRequiredService<ICrowCast>();
        var secondCrowCast = second.Services.GetRequiredService<ICrowCast>();
        var deadline = DateTimeOffset.UtcNow.AddSeconds(20);
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (firstCrowCast.Members.Count(member => member.Status == CrowCastMemberStatus.Alive) == 2 &&
                secondCrowCast.Members.Count(member => member.Status == CrowCastMemberStatus.Alive) == 2)
                return;
            await Task.Delay(100);
        }

        throw new TimeoutException("CrowCast replicas did not converge before timeout.");
    }

    private static async Task<int> WaitForCompletedAsync(IHost host, int expected, TimeSpan timeout)
    {
        var deadline = DateTimeOffset.UtcNow.Add(timeout);
        while (true)
        {
            using var scope = host.Services.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<MuleDbContext>();
            var completed = await db.Actions.CountAsync(action => action.Status == DurableActionStatus.Completed);
            if (completed == expected || DateTimeOffset.UtcNow >= deadline)
                return completed;
            await Task.Delay(25);
        }
    }

    private static int GetFreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}

public static class FunctionalActions
{
    public static readonly ActionKey ProcessOrder = ActionKey.From("tests.crowcast.process-order.v1");
}

public sealed record FunctionalOrder(string OrderId);

[MuleAction("tests.crowcast.process-order.v1")]
public sealed class FunctionalOrderAction(
    FunctionalReplicaRuntime runtime,
    FunctionalCompletionRecorder recorder) : IMuleAction<FunctionalOrder>
{
    public async ValueTask ExecuteAsync(
        MuleActionContext<FunctionalOrder> context,
        CancellationToken cancellationToken)
    {
        await runtime.WaitIfBlockedAsync(cancellationToken);
        recorder.Record(context.Id, runtime.Name);
    }
}

public sealed class FunctionalReplicaRuntime(string name, bool blockActions)
{
    private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public string Name { get; } = name;

    public Task WaitIfBlockedAsync(CancellationToken cancellationToken)
        => blockActions ? _release.Task.WaitAsync(cancellationToken) : Task.CompletedTask;

    public void Release() => _release.TrySetResult();
}

public sealed class FunctionalCompletionRecorder
{
    private readonly ConcurrentDictionary<Ulid, string> _completed = new();

    public int UniqueActionCount => _completed.Count;

    public void Record(Ulid id, string replica) => _completed.TryAdd(id, replica);

    public int Count(string replica)
        => _completed.Count(item => string.Equals(item.Value, replica, StringComparison.Ordinal));

    public Task WaitForReplicaAsync(string replica, int minimum, TimeSpan timeout)
        => WaitAsync(() => Count(replica) >= minimum, timeout);

    public Task WaitForTotalAsync(int expected, TimeSpan timeout)
        => WaitAsync(() => _completed.Count >= expected, timeout);

    private static async Task WaitAsync(Func<bool> condition, TimeSpan timeout)
    {
        var deadline = DateTimeOffset.UtcNow.Add(timeout);
        while (!condition())
        {
            if (DateTimeOffset.UtcNow >= deadline)
                throw new TimeoutException("Mule actions did not complete before timeout.");
            await Task.Delay(25);
        }
    }
}
