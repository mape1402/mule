using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using CrowCast;
using CrowCast.Akka.DependencyInjection;
using CrowCast.Backends;
using CrowCast.DependencyInjection;
using CrowCast.Membership;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Mule;
using Mule.EntityFrameworkCore;

var databasePath = Path.Combine(Path.GetTempPath(), $"mule-crowcast-{Guid.NewGuid():N}.db");
var connectionString = $"Data Source={databasePath};Pooling=False";
var seedPort = GetFreePort();
var replicaPort = GetFreePort();
var clusterName = $"mule-sample-{Guid.NewGuid():N}";
var recorder = new CompletionRecorder();
var seedRuntime = new ReplicaRuntime("replica-a", blockActions: true);
var replicaRuntime = new ReplicaRuntime("replica-b", blockActions: false);

var seed = BuildReplica(seedRuntime, seedPort, seedPort);
var replica = BuildReplica(replicaRuntime, replicaPort, seedPort);

try
{
    await EnsureDatabaseAsync(seed);
    Console.WriteLine("Starting replica-a...");
    await seed.StartAsync();
    Console.WriteLine("Starting replica-b...");
    await replica.StartAsync();
    Console.WriteLine("Waiting for CrowCast membership convergence...");
    await WaitForClusterAsync(seed, replica);

    IReadOnlyCollection<Ulid> ids;
    using (var scope = seed.Services.CreateScope())
    {
        var mule = scope.ServiceProvider.GetRequiredService<IMuleClient>();
        ids = await mule.EnqueueManyAsync(
            Enumerable.Range(1, 8)
                .Select(index => MuleIntent.For(
                    SampleActions.ProcessOrder,
                    new ProcessOrder($"order-{index:00}")))
                .ToArray());
    }

    await recorder.WaitForReplicaAsync("replica-b", minimum: 1, TimeSpan.FromSeconds(20));
    Console.WriteLine($"replica-b accepted spillover while replica-a was saturated ({recorder.Count("replica-b")} completed).");

    seedRuntime.Release();
    await recorder.WaitForTotalAsync(ids.Count, TimeSpan.FromSeconds(20));

    var completed = await WaitForCompletedAsync(seed, ids.Count, TimeSpan.FromSeconds(10));

    Console.WriteLine($"Completed {completed}/{ids.Count} durable actions across two replicas.");
    Console.WriteLine($"replica-a: {recorder.Count("replica-a")}, replica-b: {recorder.Count("replica-b")}");

    if (completed != ids.Count || recorder.UniqueActionCount != ids.Count)
        throw new InvalidOperationException("The CrowCast sample did not complete every action exactly once.");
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

IHost BuildReplica(ReplicaRuntime runtime, int port, int seedNodePort)
{
    var builder = Host.CreateApplicationBuilder();
    builder.Logging.SetMinimumLevel(LogLevel.Information);
    builder.Logging.AddFilter("Microsoft.EntityFrameworkCore", LogLevel.Warning);
    builder.Logging.AddFilter("Akka", LogLevel.Warning);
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
        .AddActionsFromAssemblyContaining<ProcessOrderAction>());

    return builder.Build();
}

static async Task EnsureDatabaseAsync(IHost host)
{
    using var scope = host.Services.CreateScope();
    await scope.ServiceProvider.GetRequiredService<MuleDbContext>().Database.EnsureCreatedAsync();
}

static async Task WaitForClusterAsync(IHost first, IHost second)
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

static async Task<int> WaitForCompletedAsync(IHost host, int expected, TimeSpan timeout)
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

static int GetFreePort()
{
    using var listener = new TcpListener(IPAddress.Loopback, 0);
    listener.Start();
    return ((IPEndPoint)listener.LocalEndpoint).Port;
}

public static class SampleActions
{
    public static readonly ActionKey ProcessOrder = ActionKey.From("samples.crowcast.process-order.v1");
}

public sealed record ProcessOrder(string OrderId);

[MuleAction("samples.crowcast.process-order.v1")]
public sealed class ProcessOrderAction(ReplicaRuntime runtime, CompletionRecorder recorder) : IMuleAction<ProcessOrder>
{
    public async ValueTask ExecuteAsync(
        MuleActionContext<ProcessOrder> context,
        CancellationToken cancellationToken)
    {
        await runtime.WaitIfBlockedAsync(cancellationToken);
        recorder.Record(context.Id, runtime.Name);
        Console.WriteLine($"{runtime.Name} processed {context.Payload.OrderId} ({context.Id}).");
    }
}

public sealed class ReplicaRuntime(string name, bool blockActions)
{
    private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public string Name { get; } = name;

    public Task WaitIfBlockedAsync(CancellationToken cancellationToken)
        => blockActions ? _release.Task.WaitAsync(cancellationToken) : Task.CompletedTask;

    public void Release() => _release.TrySetResult();
}

public sealed class CompletionRecorder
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
