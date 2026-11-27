namespace Mule.Governance.ControlPlane.Web.Areas.MuleGovernanceControlPlane.Pages.Dashboard;

using System.Text.Json;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.Extensions.Options;
using Mule.ControlPlane;
using Mule.ControlPlane.Web;

public sealed class IndexModel : PageModel
{
    private readonly IMuleGovernanceControlPlaneQueryService _queries;
    private readonly IControlPlaneCommandService _commands;
    private readonly MuleControlPlaneWebOptions _options;
    private readonly IAuthorizationService _authorization;
    private readonly TimeProvider _timeProvider;

    public IndexModel(
        IMuleGovernanceControlPlaneQueryService queries,
        IControlPlaneCommandService commands,
        IOptions<MuleControlPlaneWebOptions> options,
        IAuthorizationService authorization,
        TimeProvider timeProvider)
    {
        _queries = queries ?? throw new ArgumentNullException(nameof(queries));
        _commands = commands ?? throw new ArgumentNullException(nameof(commands));
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
        _authorization = authorization ?? throw new ArgumentNullException(nameof(authorization));
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
    }

    public string LiveHubPath => $"/{Normalize(_options.RoutePrefix)}/live";

    public void OnGet() { }

    public async Task<IActionResult> OnGetSnapshotAsync(
        string serviceId = null,
        string environment = null,
        int days = 1,
        int? hours = null,
        CancellationToken cancellationToken = default)
    {
        var snapshot = await _queries.GetDashboardAsync(
            string.IsNullOrWhiteSpace(serviceId) ? null : ServiceId.From(serviceId),
            string.IsNullOrWhiteSpace(environment) ? null : EnvironmentId.From(environment),
            cancellationToken);
        var since = hours is > 0
            ? _timeProvider.GetUtcNow().AddHours(-hours.Value)
            : _timeProvider.GetUtcNow().AddDays(-Math.Max(1, days));
        return new JsonResult(snapshot with
        {
            RecentEvents = snapshot.RecentEvents.Where(x => x.OccurredOnUtc >= since).ToArray()
        });
    }

    public async Task<IActionResult> OnPostCommandAsync(
        [FromBody] GovernanceCommandRequest request,
        CancellationToken cancellationToken = default)
    {
        if (_options.RequireAuthorization
            && !(await _authorization.AuthorizeAsync(User, _options.ExecutePolicy)).Succeeded)
            return Forbid();
        if (request == null || string.IsNullOrWhiteSpace(request.PolicyKey))
            return BadRequest("A governance policy is required.");

        var (type, payload) = request.Operation switch
        {
            "set-limit" => (
                MuleGovernanceControlPlaneContracts.SetLimit,
                JsonSerializer.SerializeToUtf8Bytes(new MuleGovernanceSetLimitCommand(request.PolicyKey, request.Limit))),
            "pause" => (
                MuleGovernanceControlPlaneContracts.SetPaused,
                JsonSerializer.SerializeToUtf8Bytes(new MuleGovernanceSetPausedCommand(request.PolicyKey, true))),
            "resume" => (
                MuleGovernanceControlPlaneContracts.SetPaused,
                JsonSerializer.SerializeToUtf8Bytes(new MuleGovernanceSetPausedCommand(request.PolicyKey, false))),
            "reset-circuit" => (
                MuleGovernanceControlPlaneContracts.ResetCircuit,
                JsonSerializer.SerializeToUtf8Bytes(new MuleGovernanceResetCircuitCommand(request.PolicyKey))),
            _ => (default, null)
        };
        if (payload == null) return BadRequest("The governance operation is invalid.");
        var command = new ControlPlaneCommandEnvelope
        {
            CommandId = Ulid.NewUlid(),
            Kind = ControlPlaneCommandKind.Extension,
            ServiceId = ServiceId.From(request.ServiceId),
            Environment = EnvironmentId.From(request.Environment),
            TargetInstanceId = string.IsNullOrWhiteSpace(request.InstanceId) ? null : InstanceId.From(request.InstanceId),
            PayloadType = type,
            Payload = payload,
            CreatedOnUtc = _timeProvider.GetUtcNow(),
            RequestedBy = User.Identity?.Name ?? "control-plane",
            Reason = request.Reason
        };
        return new JsonResult(await _commands.ScheduleAsync(command, cancellationToken));
    }

    public async Task<IActionResult> OnGetCommandAsync(string commandId, CancellationToken cancellationToken = default)
    {
        if (!Ulid.TryParse(commandId, out var id)) return BadRequest("The command ID is invalid.");
        var result = await _commands.GetResultAsync(id, cancellationToken);
        return new JsonResult(new
        {
            Status = (result?.Status ?? ControlPlaneCommandStatus.Pending).ToString(),
            result?.ErrorCode,
            result?.Message
        });
    }

    public sealed record GovernanceCommandRequest(
        string Operation,
        string PolicyKey,
        int? Limit,
        string ServiceId,
        string Environment,
        string InstanceId,
        string Reason);

    private static string Normalize(string value)
        => string.IsNullOrWhiteSpace(value) ? "mule-control-plane" : value.Trim('/');
}
