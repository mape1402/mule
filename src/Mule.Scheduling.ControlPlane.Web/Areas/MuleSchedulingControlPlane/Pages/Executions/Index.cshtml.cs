namespace Mule.Scheduling.ControlPlane.Web.Areas.MuleSchedulingControlPlane.Pages.Executions;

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

    public async Task<IActionResult> OnGetListAsync(
        string serviceId = null,
        string environment = null,
        string search = null,
        int days = SchedulingTimeRange.DefaultDays,
        int? hours = null,
        CancellationToken cancellationToken = default)
    {
        var items = await _queries.GetOccurrencesAsync(
            SchedulingTimeRange.GetSinceUtc(days, hours, _timeProvider),
            string.IsNullOrWhiteSpace(serviceId) ? null : ServiceId.From(serviceId),
            string.IsNullOrWhiteSpace(environment) ? null : EnvironmentId.From(environment),
            search,
            cancellationToken);
        return new JsonResult(items.Select(item => new
        {
            ServiceId = item.ServiceId.Value,
            Environment = item.Environment.Value,
            InstanceId = item.InstanceId.Value,
            item.Occurrence.Id,
            item.Occurrence.ScheduleId,
            item.Occurrence.Name,
            item.Occurrence.TaskKey,
            Source = item.Occurrence.Source.ToString(),
            Status = item.Occurrence.Status.ToString(),
            item.Occurrence.ScheduledOnUtc,
            item.Occurrence.NotBeforeUtc,
            item.Occurrence.Lane,
            item.Occurrence.CorrelationId,
            item.Occurrence.ActionId,
            item.Occurrence.MaterializationAttempts,
            item.Occurrence.LastError,
            item.Occurrence.CreatedOnUtc,
            item.Occurrence.UpdatedOnUtc,
            item.Occurrence.CompletedOnUtc
        }));
    }
}
