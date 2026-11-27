namespace Mule.Recovery.ControlPlane.Web.Areas.MuleRecoveryControlPlane.Pages.Workbench;

using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.Extensions.Options;
using Mule.ControlPlane;
using Mule.ControlPlane.Web;

public sealed class IndexModel : PageModel
{
    private readonly IMuleRecoveryWorkbench _workbench;
    private readonly MuleControlPlaneWebOptions _options;
    private readonly IAuthorizationService _authorization;
    private readonly TimeProvider _timeProvider;

    public IndexModel(
        IMuleRecoveryWorkbench workbench,
        IOptions<MuleControlPlaneWebOptions> options,
        IAuthorizationService authorization,
        TimeProvider timeProvider)
    {
        _workbench = workbench ?? throw new ArgumentNullException(nameof(workbench));
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
        _authorization = authorization ?? throw new ArgumentNullException(nameof(authorization));
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
    }

    public string LiveHubPath => $"/{Normalize(_options.RoutePrefix)}/live";

    public void OnGet() { }

    public async Task<IActionResult> OnGetPreviewAsync(
        string search = null,
        string lane = null,
        string actionKey = null,
        string serviceId = null,
        string environment = null,
        int days = 1,
        int? hours = null,
        int take = 500,
        CancellationToken cancellationToken = default)
    {
        var since = hours is > 0
            ? _timeProvider.GetUtcNow().AddHours(-hours.Value)
            : _timeProvider.GetUtcNow().AddDays(-Math.Max(1, days));
        var preview = await _workbench.PreviewAsync(new(
            since,
            Empty(search),
            Empty(lane),
            Empty(actionKey),
            string.IsNullOrWhiteSpace(serviceId) ? null : ServiceId.From(serviceId),
            string.IsNullOrWhiteSpace(environment) ? null : EnvironmentId.From(environment),
            take), cancellationToken);
        return new JsonResult(preview);
    }

    public async Task<IActionResult> OnPostExecuteAsync(
        [FromBody] RecoveryBatchRequest request,
        CancellationToken cancellationToken = default)
    {
        if (_options.RequireAuthorization
            && !(await _authorization.AuthorizeAsync(User, _options.ExecutePolicy)).Succeeded)
            return Forbid();
        if (request?.ActionIds == null || request.ActionIds.Count == 0)
            return BadRequest("At least one action is required.");
        var ids = new List<Ulid>(request.ActionIds.Count);
        foreach (var value in request.ActionIds)
        {
            if (!Ulid.TryParse(value, out var id)) return BadRequest($"Action ID '{value}' is invalid.");
            ids.Add(id);
        }
        var batch = await _workbench.ExecuteAsync(new(
            ids,
            User.Identity?.Name ?? "control-plane",
            request.Reason,
            request.AllowParallelReplay,
            request.ScheduleOnUtc), cancellationToken);
        return new JsonResult(batch);
    }

    public async Task<IActionResult> OnGetBatchAsync(string batchId, CancellationToken cancellationToken = default)
    {
        if (!Ulid.TryParse(batchId, out var id)) return BadRequest("The batch ID is invalid.");
        var batch = await _workbench.GetBatchAsync(id, cancellationToken);
        return batch == null ? NotFound() : new JsonResult(batch);
    }

    public async Task<IActionResult> OnGetRecentAsync(CancellationToken cancellationToken = default)
        => new JsonResult(await _workbench.GetRecentBatchesAsync(cancellationToken));

    public sealed record RecoveryBatchRequest(
        IReadOnlyCollection<string> ActionIds,
        string Reason,
        bool AllowParallelReplay,
        DateTimeOffset? ScheduleOnUtc);

    private static string Empty(string value) => string.IsNullOrWhiteSpace(value) ? null : value.Trim();

    private static string Normalize(string value)
        => string.IsNullOrWhiteSpace(value) ? "mule-control-plane" : value.Trim('/');
}
