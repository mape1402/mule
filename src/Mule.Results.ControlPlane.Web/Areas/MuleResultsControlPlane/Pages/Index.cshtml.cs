namespace Mule.Results.ControlPlane.Web.Areas.MuleResultsControlPlane.Pages;

using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Web;

public sealed class IndexModel : PageModel
{
    private readonly IMuleResultsControlPlaneQueryService _queries;
    private readonly MuleControlPlaneWebOptions _options;
    private readonly TimeProvider _timeProvider;

    public IndexModel(
        IMuleResultsControlPlaneQueryService queries,
        IOptions<MuleControlPlaneWebOptions> options,
        TimeProvider timeProvider)
    {
        _queries = queries ?? throw new ArgumentNullException(nameof(queries));
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
    }

    public string LiveHubPath => $"/{Normalize(_options.RoutePrefix)}/live";

    public void OnGet() { }

    public async Task<IActionResult> OnGetListAsync(
        string search = null,
        string tenant = null,
        string resource = null,
        int days = 1,
        int? hours = null,
        CancellationToken cancellationToken = default)
    {
        try
        {
            var items = await _queries.GetActionsAsync(
                ResultsTimeRange.GetSinceUtc(days, hours, _timeProvider),
                search,
                string.IsNullOrWhiteSpace(tenant) ? null : TenantKey.From(tenant),
                string.IsNullOrWhiteSpace(resource) ? null : ResourceKey.From(resource),
                cancellationToken);
            return new JsonResult(items.Select(ToJson));
        }
        catch (ArgumentException exception)
        {
            return BadRequest(exception.Message);
        }
    }

    public async Task<IActionResult> OnGetDetailsAsync(
        string actionId,
        CancellationToken cancellationToken = default)
    {
        if (!Ulid.TryParse(actionId, out var id)) return BadRequest("The action ID is invalid.");
        var details = await _queries.GetActionAsync(id, cancellationToken);
        if (details == null) return NotFound();
        return new JsonResult(new
        {
            Action = ToJson(details.Action),
            details.Result,
            details.Progress
        });
    }

    private static object ToJson(MuleResultActionSummary item) => new
    {
        ServiceId = item.ServiceId.Value,
        Environment = item.Environment.Value,
        InstanceId = item.InstanceId.Value,
        ActionId = item.ActionId.ToString(),
        ActionKey = item.ActionKey.Value,
        item.Lane,
        item.CorrelationId,
        Tenant = item.Tenant?.Value,
        Resource = item.Resource?.Value,
        item.ProgressEntries,
        item.LatestPercent,
        item.LatestMessage,
        item.ResultType,
        item.ResultVersion,
        item.HasResult,
        Status = item.Status.ToString(),
        item.UpdatedOnUtc
    };

    private static string Normalize(string value)
        => string.IsNullOrWhiteSpace(value) ? "mule-control-plane" : value.Trim('/');
}
