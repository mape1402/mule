namespace Mule.Scheduling.ControlPlane.Web.Areas.MuleSchedulingControlPlane.Pages.Dashboard;

using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.Extensions.Options;
using Mule.ControlPlane;
using Mule.ControlPlane.Web;

public sealed class IndexModel : PageModel
{
    private readonly IMuleSchedulingControlPlaneQueryService _queries;
    private readonly MuleControlPlaneWebOptions _options;
    private readonly TimeProvider _timeProvider;

    public IndexModel(
        IMuleSchedulingControlPlaneQueryService queries,
        IOptions<MuleControlPlaneWebOptions> options,
        TimeProvider timeProvider)
    {
        _queries = queries ?? throw new ArgumentNullException(nameof(queries));
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
    }

    public string LiveHubPath => $"/{_options.RoutePrefix.Trim('/')}/live";

    public void OnGet() { }

    public async Task<IActionResult> OnGetSnapshotAsync(
        string serviceId = null,
        string environment = null,
        int days = SchedulingTimeRange.DefaultDays,
        int? hours = null,
        CancellationToken cancellationToken = default)
    {
        ServiceId? service = string.IsNullOrWhiteSpace(serviceId) ? null : ServiceId.From(serviceId);
        EnvironmentId? environmentId = string.IsNullOrWhiteSpace(environment) ? null : EnvironmentId.From(environment);
        var normalizedDays = SchedulingTimeRange.Normalize(days);
        var normalizedHours = SchedulingTimeRange.NormalizeHours(hours);
        var now = _timeProvider.GetUtcNow();
        var activityStart = GetActivityStart(now, normalizedDays, normalizedHours);
        var since = activityStart;
        var snapshot = await _queries.GetDashboardAsync(since, service, environmentId, cancellationToken);
        var executions = await _queries.GetOccurrencesAsync(since, service, environmentId, cancellationToken: cancellationToken);
        var activityByBucket = executions
            .Select(x => x.Occurrence)
            .Where(x => x.ScheduledOnUtc >= activityStart && x.ScheduledOnUtc <= now)
            .GroupBy(x => Bucket(x.ScheduledOnUtc, normalizedDays, normalizedHours))
            .ToDictionary(group => group.Key, group => new
            {
                Scheduled = group.Count(),
                Completed = group.Count(x => x.Status == MuleTaskOccurrenceStatus.Completed),
                Failed = group.Count(x => x.Status is MuleTaskOccurrenceStatus.Failed or MuleTaskOccurrenceStatus.Faulted)
            });
        var activity = Enumerable.Range(0, GetBucketCount(normalizedDays, normalizedHours))
            .Select(index => AddBucket(activityStart, normalizedDays, normalizedHours, index))
            .Select(onUtc =>
            {
                var hasValues = activityByBucket.TryGetValue(onUtc, out var values);
                return new
                {
                    OnUtc = onUtc,
                    Scheduled = hasValues ? values.Scheduled : 0,
                    Completed = hasValues ? values.Completed : 0,
                    Failed = hasValues ? values.Failed : 0
                };
            })
            .ToArray();
        return new JsonResult(new
        {
            snapshot.ActiveSchedules,
            snapshot.PausedSchedules,
            snapshot.PendingOccurrences,
            snapshot.RunningOccurrences,
            snapshot.FailedOccurrences,
            snapshot.CompletedOccurrences,
            Activity = activity
        });
    }

    private static DateTimeOffset Bucket(DateTimeOffset value, int days, int? hours)
    {
        var utcTicks = value.UtcDateTime.Ticks;
        var interval = GetBucketSize(days, hours);
        return new DateTimeOffset(utcTicks - utcTicks % interval.Ticks, TimeSpan.Zero);
    }

    private static DateTimeOffset GetActivityStart(DateTimeOffset now, int days, int? hours)
    {
        var lastBucket = Bucket(now, days, hours);
        return AddBucket(lastBucket, days, hours, 1 - GetBucketCount(days, hours));
    }

    private static int GetBucketCount(int days, int? hours) => hours.HasValue ? 12 : days == 1 ? 24 : days;

    private static DateTimeOffset AddBucket(DateTimeOffset value, int days, int? hours, int count)
        => value.AddTicks(GetBucketSize(days, hours).Ticks * count);

    private static TimeSpan GetBucketSize(int days, int? hours)
        => hours switch
        {
            1 => TimeSpan.FromMinutes(5),
            3 => TimeSpan.FromMinutes(15),
            6 => TimeSpan.FromMinutes(30),
            _ when days == 1 => TimeSpan.FromHours(1),
            _ => TimeSpan.FromDays(1)
        };
}
