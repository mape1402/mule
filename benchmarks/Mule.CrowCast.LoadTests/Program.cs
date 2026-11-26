using System.Collections.Concurrent;
using System.Data.Common;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using CrowCast;
using CrowCast.Akka.DependencyInjection;
using CrowCast.Backends;
using CrowCast.DependencyInjection;
using CrowCast.Membership;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Mule;
using Mule.EntityFrameworkCore;

var options = LoadTestOptions.Parse(args);
var scenarios = new[]
{
    LoadScenario.HealthyScheduled,
    LoadScenario.HealthyCrowCast,
    LoadScenario.RecoveryPolling,
    LoadScenario.RecoveryCrowCast
};
var results = new List<LoadTestResult>();

Console.WriteLine($"SQL Server: {new SqlConnectionStringBuilder(options.ConnectionString).DataSource}");
Console.WriteLine($"Actions: {options.ActionCount:N0}, iterations: {options.Iterations}, handler delay: {options.HandlerDelayMilliseconds} ms");
Console.WriteLine($"Polling: {options.PollingInterval.TotalMilliseconds:0} ms, idle observation: {options.IdleObservation.TotalMilliseconds:0} ms");

for (var iteration = 1; iteration <= options.Iterations; iteration++)
{
    var orderedScenarios = iteration % 2 == 0 ? scenarios.AsEnumerable().Reverse() : scenarios;
    foreach (var scenario in orderedScenarios)
    {
        Console.WriteLine($"[{iteration}/{options.Iterations}] {scenario}...");
        var result = await LoadTestRunner.RunAsync(scenario, iteration, options);
        results.Add(result);
        Console.WriteLine(
            $"  total={result.TotalMilliseconds:0.0} ms, enqueue={result.EnqueueMilliseconds:0.0} ms, " +
            $"throughput={result.ThroughputPerSecond:0.0}/s, first-remote={Format(result.FirstRemoteMilliseconds)}, " +
            $"idle-sql={result.IdleSqlCommands}, run-sql={result.RunSqlCommands}, " +
            $"replica-a={result.ReplicaACompleted}, replica-b={result.ReplicaBCompleted}, duplicates={result.Duplicates}");
    }
}

Console.WriteLine();
Console.WriteLine("Medians");
Console.WriteLine("| Scenario | Total | Enqueue | Throughput | First remote | Idle SQL | Run SQL | B completed | Duplicates |");
Console.WriteLine("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
foreach (var group in results.GroupBy(result => result.Scenario).OrderBy(group => group.Key))
{
    Console.WriteLine(
        $"| {group.Key} | {Median(group.Select(x => x.TotalMilliseconds)):0.0} ms | " +
        $"{Median(group.Select(x => x.EnqueueMilliseconds)):0.0} ms | " +
        $"{Median(group.Select(x => x.ThroughputPerSecond)):0.0}/s | " +
        $"{Format(MedianNullable(group.Select(x => x.FirstRemoteMilliseconds)))} | " +
        $"{Median(group.Select(x => (double)x.IdleSqlCommands)):0} | " +
        $"{Median(group.Select(x => (double)x.RunSqlCommands)):0} | " +
        $"{Median(group.Select(x => (double)x.ReplicaBCompleted)):0} | " +
        $"{Median(group.Select(x => (double)x.Duplicates)):0} |");
}

var healthyBaseline = Median(results.Where(x => x.Scenario == LoadScenario.HealthyScheduled).Select(x => x.TotalMilliseconds));
var healthyCrowCast = Median(results.Where(x => x.Scenario == LoadScenario.HealthyCrowCast).Select(x => x.TotalMilliseconds));
var pollingFirstRemote = MedianNullable(results.Where(x => x.Scenario == LoadScenario.RecoveryPolling).Select(x => x.FirstRemoteMilliseconds));
var crowCastFirstRemote = MedianNullable(results.Where(x => x.Scenario == LoadScenario.RecoveryCrowCast).Select(x => x.FirstRemoteMilliseconds));
Console.WriteLine();
Console.WriteLine($"Healthy-path CrowCast overhead: {((healthyCrowCast / healthyBaseline) - 1) * 100:0.0}%");
if (pollingFirstRemote.HasValue && crowCastFirstRemote.HasValue)
    Console.WriteLine($"Reactive first-remote improvement: {(1 - crowCastFirstRemote.Value / pollingFirstRemote.Value) * 100:0.0}%");

static string Format(double? value) => value.HasValue ? $"{value.Value:0.0} ms" : "n/a";

static double Median(IEnumerable<double> values)
{
    var ordered = values.Order().ToArray();
    if (ordered.Length == 0)
        return 0;
    var middle = ordered.Length / 2;
    return ordered.Length % 2 == 0 ? (ordered[middle - 1] + ordered[middle]) / 2 : ordered[middle];
}

static double? MedianNullable(IEnumerable<double?> values)
{
    var present = values.Where(value => value.HasValue).Select(value => value.Value).ToArray();
    return present.Length == 0 ? null : Median(present);
}

internal enum LoadScenario
{
    HealthyScheduled,
    HealthyCrowCast,
    RecoveryPolling,
    RecoveryCrowCast
}

internal sealed record LoadTestResult(
    LoadScenario Scenario,
    int Iteration,
    double TotalMilliseconds,
    double EnqueueMilliseconds,
    double ThroughputPerSecond,
    double? FirstRemoteMilliseconds,
    long IdleSqlCommands,
    long RunSqlCommands,
    int ReplicaACompleted,
    int ReplicaBCompleted,
    int Duplicates);

internal sealed record LoadTestOptions(
    string ConnectionString,
    int ActionCount,
    int Iterations,
    int HandlerDelayMilliseconds,
    int EnqueueBatchSize,
    TimeSpan PollingInterval,
    TimeSpan IdleObservation,
    TimeSpan Timeout)
{
    public static LoadTestOptions Parse(string[] args)
    {
        var values = args
            .Select((value, index) => (value, index))
            .Where(item => item.value.StartsWith("--", StringComparison.Ordinal))
            .ToDictionary(
                item => item.value[2..],
                item => item.index + 1 < args.Length ? args[item.index + 1] : string.Empty,
                StringComparer.OrdinalIgnoreCase);
        var connectionString = values.GetValueOrDefault("connection")
            ?? Environment.GetEnvironmentVariable("MULE_SQLSERVER_CONNECTION_STRING");
        if (string.IsNullOrWhiteSpace(connectionString))
            throw new InvalidOperationException(
                "Set MULE_SQLSERVER_CONNECTION_STRING or pass --connection before running the load test.");

        return new LoadTestOptions(
            connectionString,
            ParseInt(values, "actions", 10_000),
            ParseInt(values, "iterations", 3),
            ParseInt(values, "handler-delay-ms", 5),
            ParseInt(values, "enqueue-batch-size", 500),
            TimeSpan.FromMilliseconds(ParseInt(values, "polling-ms", 1_000)),
            TimeSpan.FromMilliseconds(ParseInt(values, "idle-ms", 3_000)),
            TimeSpan.FromSeconds(ParseInt(values, "timeout-seconds", 300)));
    }

    private static int ParseInt(IReadOnlyDictionary<string, string> values, string key, int fallback)
        => values.TryGetValue(key, out var value) && int.TryParse(value, out var parsed) && parsed > 0
            ? parsed
            : fallback;
}

internal static class LoadTestRunner
{
    public static async Task<LoadTestResult> RunAsync(
        LoadScenario scenario,
        int iteration,
        LoadTestOptions options)
    {
        var useCrowCast = scenario is LoadScenario.HealthyCrowCast or LoadScenario.RecoveryCrowCast;
        var recovery = scenario is LoadScenario.RecoveryPolling or LoadScenario.RecoveryCrowCast;
        var recoveryMode = scenario == LoadScenario.RecoveryPolling
            ? MuleRecoveryMode.Polling
            : MuleRecoveryMode.Scheduled;
        using var database = SqlServerLoadDatabase.Create(options.ConnectionString);
        var counter = new SqlCommandCounter();
        var probe = new LoadProbe(options.ActionCount);
        var replicaAState = new ReplicaState("replica-a", recovery);
        var replicaBState = new ReplicaState("replica-b", false);
        var clusterName = $"mule-load-{Guid.NewGuid():N}";
        var seedPort = GetFreePort();
        var replicaPort = GetFreePort();
        var replicaA = BuildReplica(
            database.ConnectionString,
            counter,
            probe,
            replicaAState,
            scenario,
            clusterName,
            seedPort,
            seedPort,
            options);
        var replicaB = BuildReplica(
            database.ConnectionString,
            counter,
            probe,
            replicaBState,
            scenario,
            clusterName,
            replicaPort,
            seedPort,
            options);
        var replicaAStarted = false;
        var replicaBStarted = false;

        try
        {
            await EnsureDatabaseAsync(replicaA);
            await replicaA.StartAsync();
            replicaAStarted = true;
            await replicaB.StartAsync();
            replicaBStarted = true;
            if (useCrowCast)
                await WaitForClusterAsync(replicaA, replicaB, options.Timeout);

            await Task.Delay(TimeSpan.FromSeconds(1));
            counter.Reset();
            await Task.Delay(options.IdleObservation);
            var idleCommands = counter.Total;

            counter.Reset();
            probe.Begin();
            var total = Stopwatch.StartNew();
            var enqueue = Stopwatch.StartNew();
            using (var scope = replicaA.Services.CreateScope())
            {
                var mule = scope.ServiceProvider.GetRequiredService<IMuleClient>();
                foreach (var batch in Enumerable.Range(0, options.ActionCount).Chunk(options.EnqueueBatchSize))
                {
                    await mule.EnqueueManyAsync(batch.Select(index => MuleIntent.For(
                        LoadActions.Execute,
                        new LoadPayload(index, options.HandlerDelayMilliseconds))));
                }
            }
            enqueue.Stop();

            if (recovery)
            {
                await probe.WaitForReplicaAsync(replicaBState.Name, 1, options.Timeout);
                replicaAState.Release();
            }

            await probe.WaitForTotalAsync(options.Timeout);
            await WaitForDurableCompletionAsync(replicaA, options.ActionCount, options.Timeout);
            total.Stop();

            return new LoadTestResult(
                scenario,
                iteration,
                total.Elapsed.TotalMilliseconds,
                enqueue.Elapsed.TotalMilliseconds,
                options.ActionCount / total.Elapsed.TotalSeconds,
                recovery ? probe.FirstStartedMilliseconds(replicaBState.Name) : null,
                idleCommands,
                counter.Total,
                probe.Count(replicaAState.Name),
                probe.Count(replicaBState.Name),
                probe.Duplicates);
        }
        finally
        {
            replicaAState.Release();
            if (replicaBStarted)
                await replicaB.StopAsync();
            if (replicaAStarted)
                await replicaA.StopAsync();
            replicaB.Dispose();
            replicaA.Dispose();
            SqlConnection.ClearAllPools();
        }
    }

    private static IHost BuildReplica(
        string connectionString,
        SqlCommandCounter counter,
        LoadProbe probe,
        ReplicaState state,
        LoadScenario scenario,
        string clusterName,
        int port,
        int seedPort,
        LoadTestOptions options)
    {
        var useCrowCast = scenario is LoadScenario.HealthyCrowCast or LoadScenario.RecoveryCrowCast;
        var recovery = scenario is LoadScenario.RecoveryPolling or LoadScenario.RecoveryCrowCast;
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddSingleton(probe);
        builder.Services.AddSingleton(state);
        builder.Services.AddDbContext<MuleDbContext>(db => db
            .UseSqlServer(connectionString, sql => sql.EnableRetryOnFailure())
            .AddInterceptors(counter));

        CrowCast.Configuration.CrowCastBuilder crowCast = null;
        if (useCrowCast)
        {
            crowCast = builder.Services.AddCrowCast(settings =>
            {
                settings.ClusterName = clusterName;
                settings.ExchangeInterval = TimeSpan.FromMilliseconds(250);
                settings.SuspectAfter = TimeSpan.FromSeconds(3);
                settings.DeadAfter = TimeSpan.FromSeconds(6);
                settings.Metadata["replica"] = state.Name;
            });
            crowCast.UseAkka(settings =>
            {
                settings.HostName = IPAddress.Loopback.ToString();
                settings.Port = port;
                settings.StartupTimeout = TimeSpan.FromSeconds(15);
                settings.ShutdownTimeout = TimeSpan.FromSeconds(10);
            });
            crowCast.UseStaticNodeDiscovery(new CrowCastEndpoint(IPAddress.Loopback.ToString(), seedPort));
        }

        builder.Services.AddMule(mule =>
        {
            mule.UseEntityFrameworkCore<MuleDbContext>();
            if (useCrowCast)
            {
                mule.UseCrowCast(crowCast, settings =>
                {
                    settings.StorageNamespace = clusterName;
                    settings.BufferCapacity = Math.Max(8_192, options.ActionCount);
                    settings.BatchSize = 512;
                    settings.BatchWindow = TimeSpan.FromMilliseconds(5);
                });
            }

            mule.Configure(settings =>
            {
                settings.RecoveryMode = scenario == LoadScenario.RecoveryPolling
                    ? MuleRecoveryMode.Polling
                    : MuleRecoveryMode.Scheduled;
                settings.DispatchInterval = options.PollingInterval;
                settings.CleanupMode = MuleCleanupMode.Disabled;
                settings.MaxAttempts = 1;
                settings.DrainUntilEmpty = true;
                settings.DispatchBatchSize = 500;
                settings.DispatchQueueCapacity = recovery && state.Name == "replica-a"
                    ? 1
                    : Math.Max(8_192, options.ActionCount);
                settings.ExecutionQueueCapacity = recovery && state.Name == "replica-a"
                    ? 1
                    : Math.Max(8_192, options.ActionCount);
                settings.WorkerCount = recovery && state.Name == "replica-a" ? 1 : 4;
                settings.MaxDegreeOfParallelism = recovery && state.Name == "replica-a" ? 1 : 64;
            });
            mule.AddActionsFromAssemblyContaining<LoadAction>();
        });

        return builder.Build();
    }

    private static async Task EnsureDatabaseAsync(IHost host)
    {
        using var scope = host.Services.CreateScope();
        await scope.ServiceProvider.GetRequiredService<MuleDbContext>().Database.EnsureCreatedAsync();
    }

    private static async Task WaitForClusterAsync(IHost first, IHost second, TimeSpan timeout)
    {
        var firstCrowCast = first.Services.GetRequiredService<ICrowCast>();
        var secondCrowCast = second.Services.GetRequiredService<ICrowCast>();
        var deadline = Stopwatch.GetTimestamp() + (long)(timeout.TotalSeconds * Stopwatch.Frequency);
        while (Stopwatch.GetTimestamp() < deadline)
        {
            if (firstCrowCast.Members.Count(member => member.Status == CrowCastMemberStatus.Alive) == 2 &&
                secondCrowCast.Members.Count(member => member.Status == CrowCastMemberStatus.Alive) == 2)
                return;
            await Task.Delay(100);
        }

        throw new TimeoutException("CrowCast replicas did not converge before timeout.");
    }

    private static async Task WaitForDurableCompletionAsync(IHost host, int expected, TimeSpan timeout)
    {
        var deadline = Stopwatch.GetTimestamp() + (long)(timeout.TotalSeconds * Stopwatch.Frequency);
        while (Stopwatch.GetTimestamp() < deadline)
        {
            using var scope = host.Services.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<MuleDbContext>();
            if (await db.Actions.CountAsync(action => action.Status == DurableActionStatus.Completed) == expected)
                return;
            await Task.Delay(25);
        }

        throw new TimeoutException($"Only part of the {expected} actions reached durable completion.");
    }

    private static int GetFreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}

internal static class LoadActions
{
    public static readonly ActionKey Execute = ActionKey.From("benchmarks.crowcast.execute.v1");
}

internal sealed record LoadPayload(int Index, int DelayMilliseconds);

[MuleAction("benchmarks.crowcast.execute.v1")]
internal sealed class LoadAction(ReplicaState state, LoadProbe probe) : IMuleAction<LoadPayload>
{
    public async ValueTask ExecuteAsync(
        MuleActionContext<LoadPayload> context,
        CancellationToken cancellationToken)
    {
        await state.WaitIfBlockedAsync(cancellationToken);
        probe.Started(context.Id, state.Name);
        if (context.Payload.DelayMilliseconds > 0)
            await Task.Delay(context.Payload.DelayMilliseconds, cancellationToken);
        probe.Completed(context.Id, state.Name);
    }
}

internal sealed class ReplicaState(string name, bool blocked)
{
    private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public string Name { get; } = name;

    public Task WaitIfBlockedAsync(CancellationToken cancellationToken)
        => blocked ? _release.Task.WaitAsync(cancellationToken) : Task.CompletedTask;

    public void Release() => _release.TrySetResult();
}

internal sealed class LoadProbe(int expected)
{
    private readonly ConcurrentDictionary<Ulid, string> _completed = new();
    private readonly ConcurrentDictionary<string, long> _firstStarted = new(StringComparer.Ordinal);
    private readonly TaskCompletionSource _done = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private long _startedOn;
    private int _duplicates;

    public int Duplicates => Volatile.Read(ref _duplicates);

    public void Begin() => Volatile.Write(ref _startedOn, Stopwatch.GetTimestamp());

    public void Started(Ulid id, string replica)
        => _firstStarted.TryAdd(replica, Stopwatch.GetTimestamp());

    public void Completed(Ulid id, string replica)
    {
        if (!_completed.TryAdd(id, replica))
        {
            Interlocked.Increment(ref _duplicates);
            return;
        }

        if (_completed.Count >= expected)
            _done.TrySetResult();
    }

    public int Count(string replica)
        => _completed.Count(item => string.Equals(item.Value, replica, StringComparison.Ordinal));

    public double? FirstStartedMilliseconds(string replica)
        => _firstStarted.TryGetValue(replica, out var timestamp)
            ? Stopwatch.GetElapsedTime(Volatile.Read(ref _startedOn), timestamp).TotalMilliseconds
            : null;

    public async Task WaitForReplicaAsync(string replica, int minimum, TimeSpan timeout)
    {
        var deadline = Stopwatch.GetTimestamp() + (long)(timeout.TotalSeconds * Stopwatch.Frequency);
        while (Count(replica) < minimum)
        {
            if (Stopwatch.GetTimestamp() >= deadline)
                throw new TimeoutException($"Replica '{replica}' did not complete work before timeout.");
            await Task.Delay(10);
        }
    }

    public Task WaitForTotalAsync(TimeSpan timeout) => _done.Task.WaitAsync(timeout);
}

internal sealed class SqlCommandCounter : DbCommandInterceptor
{
    private long _total;

    public long Total => Interlocked.Read(ref _total);

    public void Reset() => Interlocked.Exchange(ref _total, 0);

    public override InterceptionResult<DbDataReader> ReaderExecuting(
        DbCommand command,
        CommandEventData eventData,
        InterceptionResult<DbDataReader> result)
    {
        Interlocked.Increment(ref _total);
        return result;
    }

    public override ValueTask<InterceptionResult<DbDataReader>> ReaderExecutingAsync(
        DbCommand command,
        CommandEventData eventData,
        InterceptionResult<DbDataReader> result,
        CancellationToken cancellationToken = default)
    {
        Interlocked.Increment(ref _total);
        return ValueTask.FromResult(result);
    }

    public override InterceptionResult<int> NonQueryExecuting(
        DbCommand command,
        CommandEventData eventData,
        InterceptionResult<int> result)
    {
        Interlocked.Increment(ref _total);
        return result;
    }

    public override ValueTask<InterceptionResult<int>> NonQueryExecutingAsync(
        DbCommand command,
        CommandEventData eventData,
        InterceptionResult<int> result,
        CancellationToken cancellationToken = default)
    {
        Interlocked.Increment(ref _total);
        return ValueTask.FromResult(result);
    }

    public override InterceptionResult<object> ScalarExecuting(
        DbCommand command,
        CommandEventData eventData,
        InterceptionResult<object> result)
    {
        Interlocked.Increment(ref _total);
        return result;
    }

    public override ValueTask<InterceptionResult<object>> ScalarExecutingAsync(
        DbCommand command,
        CommandEventData eventData,
        InterceptionResult<object> result,
        CancellationToken cancellationToken = default)
    {
        Interlocked.Increment(ref _total);
        return ValueTask.FromResult(result);
    }
}

internal sealed class SqlServerLoadDatabase : IDisposable
{
    private SqlServerLoadDatabase(string connectionString, string databaseName)
    {
        ConnectionString = connectionString;
        DatabaseName = databaseName;
    }

    public string ConnectionString { get; }

    public string DatabaseName { get; }

    public static SqlServerLoadDatabase Create(string baseConnectionString)
    {
        var builder = new SqlConnectionStringBuilder(baseConnectionString)
        {
            InitialCatalog = $"MuleCrowCastLoad_{Guid.NewGuid():N}"
        };
        return new SqlServerLoadDatabase(builder.ConnectionString, builder.InitialCatalog);
    }

    public void Dispose()
    {
        SqlConnection.ClearAllPools();
        var builder = new SqlConnectionStringBuilder(ConnectionString)
        {
            InitialCatalog = "master"
        };
        using var connection = new SqlConnection(builder.ConnectionString);
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = $"""
IF DB_ID(N'{DatabaseName}') IS NOT NULL
BEGIN
    ALTER DATABASE [{DatabaseName}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
    DROP DATABASE [{DatabaseName}];
END
""";
        command.ExecuteNonQuery();
    }
}
