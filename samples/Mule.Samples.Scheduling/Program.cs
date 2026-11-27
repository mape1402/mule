using Microsoft.EntityFrameworkCore;
using Mule;
using Mule.Configuration;
using Mule.Scheduling;

var builder = WebApplication.CreateBuilder(args);
builder.Services.Configure<ReportScheduleSettings>(builder.Configuration.GetSection("Scheduling:Reports"));
builder.Services.AddSingleton<SampleExecutionLog>();
builder.Services.AddDbContext<SampleDbContext>(options => options.UseSqlite(
    builder.Configuration.GetConnectionString("Mule") ?? "Data Source=mule-scheduling-sample.db"));
builder.Services.AddMule(mule => mule
    .Configure(settings =>
    {
        settings.RecoveryMode = MuleRecoveryMode.Scheduled;
        settings.MaxDegreeOfParallelism = 8;
        settings.WorkerCount = 2;
    })
    .UseEntityFrameworkCore<SampleDbContext>()
    .UseScheduling(scheduling => scheduling
        .Configure(settings =>
        {
            settings.Mode = MuleSchedulingMode.Scheduled;
            settings.ScheduleBatchSize = 100;
            settings.OccurrenceBatchSize = 500;
        })
        .AddTasksFromAssemblyContaining<HeartbeatTask>()
        .AddTask<ConfiguredReportTask>(
            MuleTaskName.From("sample.reports.configured"),
            (services, schedule) =>
            {
                var configuration = services.GetRequiredService<Microsoft.Extensions.Options.IOptions<ReportScheduleSettings>>().Value;
                schedule.Cron = configuration.Cron;
                schedule.CronFormat = MuleCronFormat.IncludeSeconds;
                schedule.TimeZone = configuration.TimeZone;
                schedule.Lane = "reports";
            })
        .UseEntityFrameworkCore<SampleDbContext>(storage => storage
            .ConfigureSchedules(entity => entity.Property(x => x.Name).HasMaxLength(160))
            .ConfigureOccurrences(entity => entity.Property(x => x.Name).HasMaxLength(200)))));

var app = builder.Build();

await using (var scope = app.Services.CreateAsyncScope())
{
    var database = scope.ServiceProvider.GetRequiredService<SampleDbContext>();
    await database.Database.EnsureCreatedAsync();
    var scheduler = scope.ServiceProvider.GetRequiredService<IMuleTaskScheduler>();
    await scheduler.EnqueueAsync<GenerateInvoiceTask, InvoiceRequest>(
        MuleTaskName.From("sample.invoice.startup"),
        new InvoiceRequest("customer-100", 149.90m),
        options =>
        {
            options.Lane = "billing";
            options.CorrelationId = "sample-startup";
            options.Metadata["source"] = "startup";
        });
    await scheduler.ScheduleAsync<GenerateInvoiceTask, InvoiceRequest>(
        MuleTaskName.From("sample.invoice.recurring"),
        new InvoiceRequest("customer-200", 249.90m),
        options =>
        {
            options.Cron = "*/30 * * * * *";
            options.CronFormat = MuleCronFormat.IncludeSeconds;
            options.Lane = "billing";
            options.Overlap = MuleOverlapPolicy.Queue;
        });
}

app.MapGet("/", () => Results.Ok(new
{
    Name = "Mule Scheduling sample",
    Endpoints = new[] { "/schedules", "/occurrences", "/executions", "POST /enqueue/{customerId}", "POST /schedule/{customerId}" }
}));

app.MapGet("/schedules", async (SampleDbContext database, CancellationToken cancellationToken) =>
    await database.Set<MuleSchedule>().AsNoTracking().OrderBy(x => x.Name).ToArrayAsync(cancellationToken));

app.MapGet("/occurrences", async (SampleDbContext database, CancellationToken cancellationToken) =>
    await database.Set<MuleTaskOccurrence>().AsNoTracking().OrderByDescending(x => x.CreatedOnUtc).Take(100).ToArrayAsync(cancellationToken));

app.MapGet("/executions", (SampleExecutionLog log) => log.Entries.ToArray());

app.MapPost("/enqueue/{customerId}", async (
    string customerId,
    decimal amount,
    IMuleTaskScheduler scheduler,
    CancellationToken cancellationToken) =>
{
    var receipt = await scheduler.EnqueueAsync<GenerateInvoiceTask, InvoiceRequest>(
        MuleTaskName.From($"sample.invoice.{Ulid.NewUlid()}"),
        new InvoiceRequest(customerId, amount),
        options => options.CorrelationId = $"invoice-{customerId}",
        cancellationToken);
    return Results.Accepted("/occurrences", receipt);
});

app.MapPost("/schedule/{customerId}", async (
    string customerId,
    decimal amount,
    string cron,
    IMuleTaskScheduler scheduler,
    CancellationToken cancellationToken) =>
{
    var receipt = await scheduler.ScheduleAsync<GenerateInvoiceTask, InvoiceRequest>(
        MuleTaskName.From($"sample.invoice.schedule.{customerId}"),
        new InvoiceRequest(customerId, amount),
        options =>
        {
            options.Cron = cron;
            options.CronFormat = MuleCronFormat.IncludeSeconds;
            options.Lane = "billing";
        },
        cancellationToken);
    return Results.Accepted("/schedules", receipt);
});

app.Run();

public sealed class SampleDbContext(DbContextOptions<SampleDbContext> options) : DbContext(options);

public sealed record InvoiceRequest(string CustomerId, decimal Amount);

public sealed class GenerateInvoiceTask(SampleExecutionLog log) : IMuleTask<InvoiceRequest>
{
    public static MuleTaskKey Key => MuleTaskKey.From("sample.generate-invoice.v1");

    public async ValueTask ExecuteAsync(MuleTaskContext<InvoiceRequest> context, CancellationToken cancellationToken)
    {
        await Task.Delay(Random.Shared.Next(50, 150), cancellationToken);
        log.Add(context.Name, $"Generated invoice for {context.Request.CustomerId}: {context.Request.Amount:C}");
    }
}

[MuleSchedule("*/15 * * * * *", CronFormat = MuleCronFormat.IncludeSeconds, Lane = "maintenance")]
public sealed class HeartbeatTask(SampleExecutionLog log) : IMuleTask
{
    public static MuleTaskKey Key => MuleTaskKey.From("sample.heartbeat.v1");

    public ValueTask ExecuteAsync(MuleTaskContext context, CancellationToken cancellationToken)
    {
        log.Add(context.Name, "Heartbeat completed");
        return ValueTask.CompletedTask;
    }
}

public sealed class ConfiguredReportTask(SampleExecutionLog log) : IMuleTask
{
    public static MuleTaskKey Key => MuleTaskKey.From("sample.configured-report.v1");

    public ValueTask ExecuteAsync(MuleTaskContext context, CancellationToken cancellationToken)
    {
        log.Add(context.Name, "Configured report completed");
        return ValueTask.CompletedTask;
    }
}

public sealed class SampleExecutionLog
{
    private readonly object _gate = new();
    private readonly List<SampleExecution> _entries = [];

    public IReadOnlyCollection<SampleExecution> Entries
    {
        get { lock (_gate) return _entries.ToArray(); }
    }

    public void Add(MuleTaskName name, string message)
    {
        lock (_gate) _entries.Add(new(name.Value, message, DateTimeOffset.UtcNow));
    }
}

public sealed record SampleExecution(string Task, string Message, DateTimeOffset ExecutedOnUtc);

public sealed class ReportScheduleSettings
{
    public string Cron { get; set; } = "*/20 * * * * *";
    public string TimeZone { get; set; } = "UTC";
}
