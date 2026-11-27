namespace Mule.ControlPlane.Web.Areas.MuleControlPlane.Pages.Actions;

using System.Diagnostics;
using System.Text.Json;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.Extensions.Options;

public sealed class IndexModel : PageModel
{
    private readonly IControlPlaneQueryService _queries;
    private readonly IControlPlaneCommandService _commands;
    private readonly MuleControlPlaneWebOptions _options;
    private readonly IAuthorizationService _authorization;
    private readonly TimeProvider _timeProvider;

    public IndexModel(
        IControlPlaneQueryService queries,
        IControlPlaneCommandService commands,
        IOptions<MuleControlPlaneWebOptions> options,
        IAuthorizationService authorization,
        TimeProvider timeProvider = null)
    {
        _queries = queries;
        _commands = commands;
        _options = options.Value;
        _authorization = authorization;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    public string LiveHubPath => $"/{_options.RoutePrefix.Trim('/')}/live";
    public string ExecutePolicy => _options.ExecutePolicy;

    public void OnGet() { }

    public async Task<IActionResult> OnGetListAsync(
        int page = 1,
        int pageSize = 50,
        string search = null,
        string status = null,
        string lane = null,
        string actionKey = null,
        string tenant = null,
        string resource = null,
        int days = ControlPlaneTimeRange.DefaultDays,
        int? hours = null,
        CancellationToken cancellationToken = default)
    {
        ControlPlaneActionStatus? parsed = null;
        if (!string.IsNullOrWhiteSpace(status) && Enum.TryParse<ControlPlaneActionStatus>(status, true, out var value)) parsed = value;
        TenantKey? tenantKey;
        ResourceKey? resourceKey;
        try
        {
            tenantKey = string.IsNullOrWhiteSpace(tenant) ? null : TenantKey.From(tenant);
            resourceKey = string.IsNullOrWhiteSpace(resource) ? null : ResourceKey.From(resource);
        }
        catch (ArgumentException exception)
        {
            return BadRequest(exception.Message);
        }
        var result = await _queries.GetActionsAsync(new ControlPlaneActionQuery(
            Page: page,
            PageSize: pageSize,
            Search: search,
            Lane: lane,
            ActionKey: actionKey,
            OperationalStatus: parsed)
        {
            SinceUtc = ControlPlaneTimeRange.GetSinceUtc(days, hours, _timeProvider),
            Tenant = tenantKey,
            Resource = resourceKey
        }, cancellationToken);
        return new JsonResult(new
        {
            Items = result.Items.Select(ToJson),
            result.TotalCount,
            result.Page,
            result.PageSize
        });
    }

    public async Task<IActionResult> OnGetEventsAsync(string actionId, CancellationToken cancellationToken = default)
    {
        if (!Ulid.TryParse(actionId, out var id)) return BadRequest("The action ID is invalid.");
        var events = await _queries.GetActionEventsAsync(id, cancellationToken);
        var attempt = 0;
        var result = events.Select(item =>
        {
            var details = ReadEventDetails(item.Payload);
            if (item.Kind == ControlPlaneEventKind.AttemptStarted)
                attempt = details.Attempt ?? attempt + 1;
            var eventAttempt = item.Kind is ControlPlaneEventKind.AttemptStarted
                or ControlPlaneEventKind.AttemptFailed
                or ControlPlaneEventKind.RetryScheduled
                or ControlPlaneEventKind.RetriesExhausted
                    ? attempt
                    : (int?)null;
            return new
            {
                EventId = item.EventId.ToString(),
                item.Sequence,
                Kind = item.Kind.ToString(),
                ActionId = item.ActionId.ToString(),
                ServiceId = item.Agent.ServiceId.Value,
                Environment = item.Agent.Environment.Value,
                InstanceId = item.Agent.InstanceId.Value,
                item.CorrelationId,
                TraceId = ReadTraceId(item.Metadata),
                Attempt = eventAttempt,
                details.Error,
                details.NextAttemptOnUtc,
                OccurredOnUtc = item.OccurredOnUtc,
                PayloadType = item.PayloadType.Value
            };
        }).ToArray();
        return new JsonResult(result);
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

    public async Task<IActionResult> OnPostCancelAsync([FromBody] ActionCommandRequest request, CancellationToken cancellationToken = default)
    {
        if (!await CanExecuteAsync()) return Forbid();
        if (!Ulid.TryParse(request.ActionId, out var actionId)) return BadRequest("The action ID is invalid.");
        var command = CreateCommand(request, ControlPlaneCommandKind.CancelAction,
            ContractType.From("mule.cancel-action.v1"), JsonSerializer.SerializeToUtf8Bytes(new CancelActionCommand(actionId)));
        return new JsonResult(await _commands.ScheduleAsync(command, cancellationToken));
    }

    public async Task<IActionResult> OnPostReplayAsync([FromBody] ActionCommandRequest request, CancellationToken cancellationToken = default)
    {
        if (!await CanExecuteAsync()) return Forbid();
        if (!Ulid.TryParse(request.ActionId, out var actionId)) return BadRequest("The action ID is invalid.");
        var requestId = Ulid.NewUlid();
        var payload = new ReplayActionCommand(actionId, requestId, User.Identity?.Name ?? "control-plane", request.Reason);
        var command = CreateCommand(request, ControlPlaneCommandKind.ReplayAction,
            ContractType.From("mule.replay-action.v1"), JsonSerializer.SerializeToUtf8Bytes(payload));
        return new JsonResult(await _commands.ScheduleAsync(command, cancellationToken));
    }

    private ControlPlaneCommandEnvelope CreateCommand(ActionCommandRequest request, ControlPlaneCommandKind kind, ContractType payloadType, byte[] payload)
        => new()
        {
            CommandId = Ulid.NewUlid(),
            Kind = kind,
            ServiceId = ServiceId.From(request.ServiceId),
            Environment = EnvironmentId.From(request.Environment),
            PayloadType = payloadType,
            Payload = payload,
            CreatedOnUtc = DateTimeOffset.UtcNow,
            RequestedBy = User.Identity?.Name ?? "control-plane",
            Reason = request.Reason
        };

    private async ValueTask<bool> CanExecuteAsync()
        => !_options.RequireAuthorization || (await _authorization.AuthorizeAsync(User, _options.ExecutePolicy)).Succeeded;

    private static object ToJson(ControlPlaneActionSummary item) => new
    {
        ActionId = item.ActionId.ToString(),
        ServiceId = item.ServiceId.Value,
        Environment = item.Environment.Value,
        InstanceId = item.InstanceId.Value,
        ActionKey = item.ActionKey.Value,
        item.Lane,
        item.TraceId,
        item.CorrelationId,
        Tenant = item.Tenant?.Value,
        Resource = item.Resource?.Value,
        ReplayOfActionId = item.ReplayOfActionId?.ToString(),
        ReplayRootActionId = item.ReplayRootActionId?.ToString(),
        ReplayActionId = item.ReplayActionId?.ToString(),
        item.ReplaySequence,
        Status = item.OperationalStatus.ToString(),
        DurableStatus = item.Status.ToString(),
        item.Attempts,
        item.LastError,
        item.CreatedOnUtc,
        item.UpdatedOnUtc,
        item.NextAttemptOnUtc,
        item.TerminalOnUtc
    };

    private static EventDetails ReadEventDetails(byte[] payload)
    {
        if (payload == null || payload.Length == 0)
            return new EventDetails();

        try
        {
            using var document = JsonDocument.Parse(payload);
            if (document.RootElement.ValueKind != JsonValueKind.Object)
                return new EventDetails();

            var properties = document.RootElement.EnumerateObject().ToArray();
            var attempt = Property(properties, "attempt");
            var error = Property(properties, "error");
            var nextAttempt = Property(properties, "nextAttemptOnUtc");
            return new EventDetails
            {
                Attempt = attempt is { ValueKind: JsonValueKind.Number } && attempt.Value.TryGetInt32(out var value)
                    ? value
                    : null,
                Error = error is { ValueKind: JsonValueKind.String } ? error.Value.GetString() : null,
                NextAttemptOnUtc = nextAttempt is { ValueKind: JsonValueKind.String }
                    && nextAttempt.Value.TryGetDateTimeOffset(out var parsed)
                        ? parsed
                        : null
            };
        }
        catch (JsonException)
        {
            return new EventDetails();
        }
    }

    private static JsonElement? Property(IEnumerable<JsonProperty> properties, string name)
        => properties.FirstOrDefault(item => string.Equals(item.Name, name, StringComparison.OrdinalIgnoreCase)).Value;

    private static string ReadTraceId(IReadOnlyDictionary<string, string> metadata)
    {
        if (metadata == null)
            return null;
        var traceParent = metadata.FirstOrDefault(item =>
            string.Equals(item.Key, "traceparent", StringComparison.OrdinalIgnoreCase)).Value;
        var traceState = metadata.FirstOrDefault(item =>
            string.Equals(item.Key, "tracestate", StringComparison.OrdinalIgnoreCase)).Value;
        return ActivityContext.TryParse(traceParent, traceState, true, out var context)
            ? context.TraceId.ToHexString()
            : null;
    }

    public sealed record ActionCommandRequest(string ActionId, string ServiceId, string Environment, string Reason);

    private sealed record EventDetails
    {
        public int? Attempt { get; init; }
        public string Error { get; init; }
        public DateTimeOffset? NextAttemptOnUtc { get; init; }
    }
}
