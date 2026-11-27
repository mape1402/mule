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
        CancellationToken cancellationToken = default)
    {
        ServiceId? service = string.IsNullOrWhiteSpace(serviceId) ? null : ServiceId.From(serviceId);
        EnvironmentId? environmentId = string.IsNullOrWhiteSpace(environment) ? null : EnvironmentId.From(environment);
        var normalizedDays = SchedulingTimeRange.Normalize(days);
        var since = SchedulingTimeRange.GetSinceUtc(normalizedDays, _timeProvider);
        var snapshot = await _queries.GetDashboardAsync(since, service, environmentId, cancellationToken);
        var executions = await _queries.GetOccurrencesAsync(since, service, environmentId, cancellationToken: cancellationToken);
        var activity = executions
            .GroupBy(x => Bucket(x.Occurrence.CreatedOnUtc, normalizedDays))
            .OrderBy(x => x.Key)
            .Select(group => new
            {
                OnUtc = group.Key,
                Scheduled = group.Count(),
                Completed = group.Count(x => x.Occurrence.Status == MuleTaskOccurrenceStatus.Completed),
                Failed = group.Count(x => x.Occurrence.Status is MuleTaskOccurrenceStatus.Failed or MuleTaskOccurrenceStatus.Faulted)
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

    private static DateTimeOffset Bucket(DateTimeOffset value, int days)
        => days == 1
            ? new(value.Year, value.Month, value.Day, value.Hour, 0, 0, TimeSpan.Zero)
            : new(value.Year, value.Month, value.Day, 0, 0, 0, TimeSpan.Zero);
}
