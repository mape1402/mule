namespace Mule.ExecutionPlans.ControlPlane.Web.Areas.MuleExecutionPlansControlPlane.Pages;

using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Web;

public sealed class IndexModel : PageModel
{
    private readonly IMuleExecutionPlansControlPlaneQueryService _queries;
    private readonly MuleControlPlaneWebOptions _options;
    private readonly TimeProvider _timeProvider;

    public IndexModel(
        IMuleExecutionPlansControlPlaneQueryService queries,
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
        string status = null,
        string tenant = null,
        string resource = null,
        int days = 1,
        int? hours = null,
        CancellationToken cancellationToken = default)
    {
        try
        {
            MuleExecutionPlanStatus? parsedStatus = null;
            if (!string.IsNullOrWhiteSpace(status))
            {
                if (!Enum.TryParse<MuleExecutionPlanStatus>(status, true, out var value))
                    return BadRequest("The execution plan status is invalid.");
                parsedStatus = value;
            }
            var items = await _queries.GetPlansAsync(
                ExecutionPlansTimeRange.GetSinceUtc(days, hours, _timeProvider),
                search,
                parsedStatus,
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
        string planId,
        CancellationToken cancellationToken = default)
    {
        if (!Ulid.TryParse(planId, out var id)) return BadRequest("The execution plan ID is invalid.");
        var details = await _queries.GetPlanAsync(id, cancellationToken);
        if (details == null) return NotFound();
        return new JsonResult(new
        {
            Plan = ToJson(details.Plan),
            Steps = details.Steps.Select(step => new
            {
                StepId = step.StepId.ToString(),
                step.StepKey,
                ActionKey = step.ActionKey.Value,
                ActionId = step.ActionId?.ToString(),
                step.Lane,
                Status = step.Status.ToString(),
                step.DependsOn,
                step.Error,
                step.UpdatedOnUtc
            })
        });
    }

    private static object ToJson(MuleExecutionPlanSummary item) => new
    {
        ServiceId = item.ServiceId.Value,
        Environment = item.Environment.Value,
        InstanceId = item.InstanceId.Value,
        PlanId = item.PlanId.ToString(),
        item.PlanKey,
        Status = item.Status.ToString(),
        item.CorrelationId,
        Tenant = item.Tenant?.Value,
        Resource = item.Resource?.Value,
        item.Error,
        item.TotalSteps,
        item.CompletedSteps,
        item.FailedSteps,
        item.ActiveSteps,
        item.UpdatedOnUtc
    };

    private static string Normalize(string value)
        => string.IsNullOrWhiteSpace(value) ? "mule-control-plane" : value.Trim('/');
}
