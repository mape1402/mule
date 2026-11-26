namespace Mule.ControlPlane.Web.Areas.MuleControlPlane.Pages.Commands;

using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.Extensions.Options;

public sealed class IndexModel(IControlPlaneQueryService queries, IOptions<MuleControlPlaneWebOptions> options) : PageModel
{
    public string LiveHubPath => $"/{options.Value.RoutePrefix.Trim('/')}/live";
    public void OnGet() { }
    public async Task<IActionResult> OnGetListAsync(CancellationToken cancellationToken = default)
    {
        var items = await queries.GetCommandsAsync(cancellationToken: cancellationToken);
        return new JsonResult(new
        {
            Items = items.Select(item => new
            {
                CommandId = item.CommandId.ToString(),
                Kind = item.Kind.ToString(),
                ServiceId = item.ServiceId.Value,
                Environment = item.Environment.Value,
                TargetInstanceId = item.TargetInstanceId?.Value,
                Status = item.Status.ToString(),
                item.CreatedOnUtc,
                item.ResultOnUtc,
                item.RequestedBy,
                item.ErrorCode,
                item.Message,
                RelatedActionId = item.RelatedActionId?.ToString(),
                item.TraceId,
                item.CorrelationId
            })
        });
    }
}
