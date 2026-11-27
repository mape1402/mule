namespace Mule.ControlPlane.Web.Areas.MuleControlPlane.Pages.Dashboard;

using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.Extensions.Options;

public sealed class IndexModel : PageModel
{
    private readonly IControlPlaneQueryService _queries;
    private readonly MuleControlPlaneWebOptions _options;
    private readonly TimeProvider _timeProvider;

    public IndexModel(
        IControlPlaneQueryService queries,
        IOptions<MuleControlPlaneWebOptions> options,
        TimeProvider timeProvider)
    {
        _queries = queries;
        _options = options.Value;
        _timeProvider = timeProvider;
    }

    public string LiveHubPath => $"/{_options.RoutePrefix.Trim('/')}/live";

    public void OnGet() { }

    public async Task<IActionResult> OnGetSnapshotAsync(
        string serviceId = null,
        string environment = null,
        int days = ControlPlaneTimeRange.DefaultDays,
        int? hours = null,
        CancellationToken cancellationToken = default)
        => new JsonResult(await _queries.GetDashboardAsync(
            string.IsNullOrWhiteSpace(serviceId) ? null : ServiceId.From(serviceId),
            string.IsNullOrWhiteSpace(environment) ? null : EnvironmentId.From(environment),
            ControlPlaneTimeRange.GetSinceUtc(days, hours, _timeProvider),
            cancellationToken));
}
