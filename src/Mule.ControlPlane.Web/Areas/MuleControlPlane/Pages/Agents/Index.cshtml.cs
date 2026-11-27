namespace Mule.ControlPlane.Web.Areas.MuleControlPlane.Pages.Agents;

using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.Extensions.Options;

public sealed class IndexModel(
    IControlPlaneQueryService queries,
    IOptions<MuleControlPlaneWebOptions> options,
    TimeProvider timeProvider) : PageModel
{
    public string LiveHubPath => $"/{options.Value.RoutePrefix.Trim('/')}/live";
    public void OnGet() { }
    public async Task<IActionResult> OnGetListAsync(
        int days = ControlPlaneTimeRange.DefaultDays,
        int? hours = null,
        CancellationToken cancellationToken = default)
    {
        var items = await queries.GetAgentsAsync(
            serviceId: null,
            environment: null,
            sinceUtc: ControlPlaneTimeRange.GetSinceUtc(days, hours, timeProvider),
            cancellationToken: cancellationToken);
        return new JsonResult(new
        {
            Items = items.Select(item => new
            {
                ServiceId = item.ServiceId.Value,
                Environment = item.Environment.Value,
                InstanceId = item.InstanceId.Value,
                item.ApplicationVersion,
                item.LastSeenOnUtc,
                item.LastAcknowledgedSequence,
                item.PendingJournalEntries,
                item.OldestJournalEntryOnUtc
            })
        });
    }
}
