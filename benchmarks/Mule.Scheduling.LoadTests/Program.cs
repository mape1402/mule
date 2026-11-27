using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Mule;
using Mule.Configuration;
using Mule.Scheduling;

var settings = LoadSettings(args);
var databasePath = Path.GetFullPath(settings.DatabasePath);
Directory.CreateDirectory(Path.GetDirectoryName(databasePath)!);
if (File.Exists(databasePath)) File.Delete(databasePath);
var connectionString = $"Data Source={databasePath};Cache=Shared;Default Timeout=30";
var executions = new ExecutionCounter(settings.HandlerDelay);

using var first = BuildReplica("replica-a", connectionString, settings, executions);
using var second = BuildReplica("replica-b", connectionString, settings, executions);
await EnsureDatabaseAsync(first.Services);
var enqueueTimer = Stopwatch.StartNew();
await EnqueueAsync(first.Services, settings.Actions);
enqueueTimer.Stop();
Console.WriteLine($"Enqueued {settings.Actions:N0} occurrences in {enqueueTimer.Elapsed.TotalMilliseconds:N1} ms.");

var timer = Stopwatch.StartNew();
await first.StartAsync();
Console.WriteLine("Replica A started.");
await second.StartAsync();
Console.WriteLine("Replica B started.");

using var timeout = new CancellationTokenSource(settings.Timeout);
var completed = await WaitForCompletionAsync(first.Services, settings.Actions, timeout.Token);
timer.Stop();

await second.StopAsync();
await first.StopAsync();

var duplicates = executions.Counts.Values.Count(count => count > 1);
var throughput = completed / timer.Elapsed.TotalSeconds;
Console.WriteLine($"Actions:    {settings.Actions:N0}");
Console.WriteLine($"Completed:  {completed:N0}");
Console.WriteLine($"Duplicates: {duplicates:N0}");
Console.WriteLine($"Enqueue:    {enqueueTimer.Elapsed.TotalMilliseconds:N1} ms");
Console.WriteLine($"Total:      {timer.Elapsed.TotalMilliseconds:N1} ms");
Console.WriteLine($"Throughput: {throughput:N1} actions/s");

if (completed != settings.Actions || duplicates != 0)
    return 1;
return 0;

static IHost BuildReplica(
    string instanceId,
    string connectionString,
    LoadSettings settings,
    ExecutionCounter executions)
    => Host.CreateDefaultBuilder()
        .ConfigureLogging(logging => logging.SetMinimumLevel(LogLevel.Warning))
        .ConfigureServices(services =>
        {
            services.AddSingleton(executions);
            services.AddDbContext<LoadDbContext>(options => options.UseSqlite(connectionString));
            services.AddMule(mule => mule
                .Configure(options =>
                {
                    options.MaxDegreeOfParallelism = settings.Parallelism;
                    options.WorkerCount = Math.Max(2, Environment.ProcessorCount);
                    options.RecoveryMode = MuleRecoveryMode.Polling;
                    options.DispatchInterval = TimeSpan.FromMilliseconds(250);
                    options.DispatchBatchSize = settings.BatchSize;
                    options.DrainUntilEmpty = true;
                    options.MaxDrainBatchesPerCycle = int.MaxValue;
                    options.RetryDelay = TimeSpan.FromMilliseconds(100);
                })
                .UseEntityFrameworkCore<LoadDbContext>()
                .UseScheduling(scheduling => scheduling
                    .Configure(options =>
                    {
                        options.InstanceId = instanceId;
                        options.Mode = MuleSchedulingMode.Scheduled;
                        options.OccurrenceBatchSize = settings.BatchSize;
                        options.ScheduleBatchSize = settings.BatchSize;
                    })
                    .AddTask<LoadTask, LoadRequest>()
                    .UseEntityFrameworkCore<LoadDbContext>()));
        })
        .Build();

static async Task EnsureDatabaseAsync(IServiceProvider services)
{
    await using var scope = services.CreateAsyncScope();
    var database = scope.ServiceProvider.GetRequiredService<LoadDbContext>();
    await database.Database.EnsureCreatedAsync();
    await database.Database.ExecuteSqlRawAsync("PRAGMA journal_mode=WAL;");
    await database.Database.ExecuteSqlRawAsync("PRAGMA synchronous=NORMAL;");
}

static async Task EnqueueAsync(IServiceProvider services, int count)
{
    await using var scope = services.CreateAsyncScope();
    var scheduler = scope.ServiceProvider.GetRequiredService<IMuleTaskScheduler>();
    for (var index = 0; index < count; index++)
    {
        await scheduler.EnqueueAsync<LoadTask, LoadRequest>(
            MuleTaskName.From($"load.{index}"),
            new LoadRequest(index),
            options =>
            {
                options.Lane = "load";
                options.CorrelationId = $"load-{index}";
            });
    }
}

static async Task<int> WaitForCompletionAsync(
    IServiceProvider services,
    int expected,
    CancellationToken cancellationToken)
{
    var completed = 0;
    var lastReported = -1;
    var lastReportOnUtc = DateTimeOffset.MinValue;
    while (completed < expected)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await using var scope = services.CreateAsyncScope();
        var occurrences = scope.ServiceProvider.GetRequiredService<LoadDbContext>()
            .Set<MuleTaskOccurrence>()
            .AsNoTracking();
        completed = await occurrences.CountAsync(
            item => item.Status == MuleTaskOccurrenceStatus.Completed,
            cancellationToken);
        var now = DateTimeOffset.UtcNow;
        if (lastReported < 0
            || completed == expected
            || completed >= lastReported + 100
            || now - lastReportOnUtc >= TimeSpan.FromSeconds(5))
        {
            var occurrenceStates = await occurrences.Select(item => item.Status).ToArrayAsync(cancellationToken);
            var actionStates = await scope.ServiceProvider.GetRequiredService<LoadDbContext>()
                .Set<DurableAction>()
                .AsNoTracking()
                .Select(item => item.Status)
                .ToArrayAsync(cancellationToken);
            Console.WriteLine(
                $"Progress: {completed:N0}/{expected:N0}; occurrences [{Summarize(occurrenceStates)}]; actions [{Summarize(actionStates)}].");
            lastReported = completed;
            lastReportOnUtc = now;
        }
        if (completed < expected)
            await Task.Delay(100, cancellationToken);
    }
    return completed;
}

static string Summarize<T>(IEnumerable<T> values) where T : struct, Enum
    => string.Join(", ", values
        .GroupBy(value => value)
        .OrderBy(group => group.Key)
        .Select(group => $"{group.Key}={group.Count():N0}"));

static LoadSettings LoadSettings(string[] args)
{
    var values = args
        .Select((value, index) => (value, index))
        .Where(item => item.value.StartsWith("--", StringComparison.Ordinal))
        .ToDictionary(
            item => item.value[2..],
            item => item.index + 1 < args.Length ? args[item.index + 1] : string.Empty,
            StringComparer.OrdinalIgnoreCase);
    return new(
        ReadInt(values, "actions", 10_000),
        ReadInt(values, "parallelism", Math.Max(32, Environment.ProcessorCount * 8)),
        ReadInt(values, "batch-size", 500),
        TimeSpan.FromMilliseconds(ReadInt(values, "handler-delay-ms", 5)),
        TimeSpan.FromSeconds(ReadInt(values, "timeout-seconds", 300)),
        values.GetValueOrDefault("database", Path.Combine("BenchmarkDotNet.Artifacts", "scheduling-load.db")));
}

static int ReadInt(IReadOnlyDictionary<string, string> values, string name, int defaultValue)
    => values.TryGetValue(name, out var value) && int.TryParse(value, out var parsed) && parsed > 0
        ? parsed
        : defaultValue;

internal sealed record LoadSettings(
    int Actions,
    int Parallelism,
    int BatchSize,
    TimeSpan HandlerDelay,
    TimeSpan Timeout,
    string DatabasePath);

internal sealed record LoadRequest(int Sequence);

internal sealed class LoadTask(ExecutionCounter executions) : IMuleTask<LoadRequest>
{
    public static MuleTaskKey Key => MuleTaskKey.From("benchmarks.scheduling-load.v1");

    public async ValueTask ExecuteAsync(
        MuleTaskContext<LoadRequest> context,
        CancellationToken cancellationToken = default)
    {
        await Task.Delay(executions.Delay, cancellationToken);
        executions.Counts.AddOrUpdate(context.OccurrenceId, 1, (_, count) => count + 1);
    }
}

internal sealed class ExecutionCounter(TimeSpan delay)
{
    public TimeSpan Delay { get; } = delay;
    public ConcurrentDictionary<Ulid, int> Counts { get; } = new();
}

internal sealed class LoadDbContext(DbContextOptions<LoadDbContext> options) : DbContext(options);
