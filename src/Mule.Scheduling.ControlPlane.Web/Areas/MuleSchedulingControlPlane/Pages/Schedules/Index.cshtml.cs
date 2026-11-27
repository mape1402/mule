namespace Mule.Scheduling.ControlPlane.Web.Areas.MuleSchedulingControlPlane.Pages.Schedules;

using System.Text.Json;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.Extensions.Options;
using Mule.ControlPlane;
using Mule.ControlPlane.Web;

public sealed class IndexModel : PageModel
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private readonly IMuleSchedulingControlPlaneQueryService _queries;
    private readonly IControlPlaneCommandService _commands;
    private readonly MuleControlPlaneWebOptions _options;
    private readonly IAuthorizationService _authorization;
    private readonly TimeProvider _timeProvider;

    public IndexModel(
        IMuleSchedulingControlPlaneQueryService queries,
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

    public string LiveHubPath => $"/{_options.RoutePrefix.Trim('/')}/live";

    public void OnGet() { }

    public async Task<IActionResult> OnGetListAsync(
        string serviceId = null,
        string environment = null,
        string search = null,
        CancellationToken cancellationToken = default)
    {
        var items = await _queries.GetSchedulesAsync(
            ParseService(serviceId), ParseEnvironment(environment), search, cancellationToken);
        return new JsonResult(items.Select(item => new
        {
            ServiceId = item.ServiceId.Value,
            Environment = item.Environment.Value,
            InstanceId = item.InstanceId.Value,
            item.Schedule.Id,
            item.Schedule.Name,
            item.Schedule.TaskKey,
            item.Schedule.Cron,
            CronFormat = item.Schedule.CronFormat.ToString(),
            item.Schedule.TimeZone,
            item.Schedule.Lane,
            Misfire = item.Schedule.Misfire.ToString(),
            Overlap = item.Schedule.Overlap.ToString(),
            Status = item.Schedule.Status.ToString(),
            item.Schedule.Revision,
            item.Schedule.Occurrences,
            item.Schedule.NextOccurrenceOnUtc,
            item.Schedule.CreatedOnUtc,
            item.Schedule.UpdatedOnUtc
        }));
    }

    public async Task<IActionResult> OnPostCommandAsync(
        [FromBody] ScheduleCommandRequest request,
        CancellationToken cancellationToken = default)
    {
        if (!await CanExecuteAsync()) return Forbid();
        if (request == null || string.IsNullOrWhiteSpace(request.Name)) return BadRequest("The schedule name is required.");
        if (!TryGetCommandType(request.Operation, out var commandType)) return BadRequest("The schedule operation is invalid.");
        var now = _timeProvider.GetUtcNow();
        var command = new ControlPlaneCommandEnvelope
        {
            CommandId = Ulid.NewUlid(),
            Kind = ControlPlaneCommandKind.Extension,
            ServiceId = ServiceId.From(request.ServiceId),
            Environment = EnvironmentId.From(request.Environment),
            PayloadType = commandType,
            Payload = JsonSerializer.SerializeToUtf8Bytes(new MuleSchedulingScheduleCommand(request.Name), Json),
            CreatedOnUtc = now,
            ExpiresOnUtc = now.AddMinutes(5),
            RequestedBy = User.Identity?.Name ?? "control-plane",
            Reason = request.Reason
        };
        var scheduled = await _commands.ScheduleAsync(command, cancellationToken);
        return new JsonResult(new { CommandId = scheduled.CommandId.ToString() });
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

    private async ValueTask<bool> CanExecuteAsync()
        => !_options.RequireAuthorization || (await _authorization.AuthorizeAsync(User, _options.ExecutePolicy)).Succeeded;

    private static bool TryGetCommandType(string operation, out ContractType commandType)
    {
        commandType = operation?.Trim().ToLowerInvariant() switch
        {
            "pause" => MuleSchedulingControlPlaneContracts.PauseSchedule,
            "resume" => MuleSchedulingControlPlaneContracts.ResumeSchedule,
            "trigger" => MuleSchedulingControlPlaneContracts.TriggerSchedule,
            "delete" => MuleSchedulingControlPlaneContracts.DeleteSchedule,
            _ => default
        };
        return commandType != default;
    }

    private static ServiceId? ParseService(string value)
        => string.IsNullOrWhiteSpace(value) ? null : ServiceId.From(value);

    private static EnvironmentId? ParseEnvironment(string value)
        => string.IsNullOrWhiteSpace(value) ? null : EnvironmentId.From(value);

    public sealed record ScheduleCommandRequest(
        string Name,
        string ServiceId,
        string Environment,
        string Operation,
        string Reason);
}
