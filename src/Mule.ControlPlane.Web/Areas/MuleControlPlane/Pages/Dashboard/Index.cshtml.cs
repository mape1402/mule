namespace Mule.ControlPlane.Web.Areas.MuleControlPlane.Pages.Dashboard;

using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.Extensions.Options;

public sealed class IndexModel : PageModel
{
    private readonly IControlPlaneQueryService _queries;
    private readonly MuleControlPlaneWebOptions _options;

    public IndexModel(IControlPlaneQueryService queries, IOptions<MuleControlPlaneWebOptions> options)
    {
        _queries = queries;
        _options = options.Value;
    }

    public string LiveHubPath => $"/{_options.RoutePrefix.Trim('/')}/live";

    public void OnGet() { }

    public async Task<IActionResult> OnGetSnapshotAsync(string serviceId = null, string environment = null, CancellationToken cancellationToken = default)
        => new JsonResult(await _queries.GetDashboardAsync(
            string.IsNullOrWhiteSpace(serviceId) ? null : ServiceId.From(serviceId),
            string.IsNullOrWhiteSpace(environment) ? null : EnvironmentId.From(environment),
            cancellationToken));
}
