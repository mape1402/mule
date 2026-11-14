namespace Mule.ControlPlane.Web;

using System.Threading.Channels;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Mule.ControlPlane.Server;

internal sealed class ControlPlaneChangeQueue : IControlPlaneChangePublisher
{
    private readonly Channel<ControlPlaneChange> _channel = Channel.CreateBounded<ControlPlaneChange>(new BoundedChannelOptions(4096)
    {
        SingleReader = true,
        SingleWriter = false,
        FullMode = BoundedChannelFullMode.DropOldest
    });

    public ChannelReader<ControlPlaneChange> Reader => _channel.Reader;

    public ValueTask PublishAsync(ControlPlaneChange change, CancellationToken cancellationToken = default)
    {
        _channel.Writer.TryWrite(change);
        return ValueTask.CompletedTask;
    }
}

internal sealed class SignalRControlPlaneChangeDispatcher : BackgroundService
{
    private readonly ControlPlaneChangeQueue _queue;
    private readonly IHubContext<ControlPlaneChangeHub> _hub;
    private readonly ILogger<SignalRControlPlaneChangeDispatcher> _logger;

    public SignalRControlPlaneChangeDispatcher(
        ControlPlaneChangeQueue queue,
        IHubContext<ControlPlaneChangeHub> hub,
        ILogger<SignalRControlPlaneChangeDispatcher> logger)
    {
        _queue = queue;
        _hub = hub;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (await _queue.Reader.WaitToReadAsync(stoppingToken))
        {
            var changes = new Dictionary<string, ControlPlaneChange>(StringComparer.Ordinal);
            while (_queue.Reader.TryRead(out var change))
                changes[Key(change)] = change;
            await Task.Delay(TimeSpan.FromMilliseconds(250), stoppingToken);
            while (_queue.Reader.TryRead(out var change))
                changes[Key(change)] = change;

            foreach (var change in changes.Values)
            {
                try
                {
                    await _hub.Clients.All.SendAsync("mule.control-plane.changed", new
                    {
                        change.Scope,
                        ServiceId = change.ServiceId.Value,
                        Environment = change.Environment.Value,
                        ActionId = change.ActionId == Ulid.Empty ? null : change.ActionId.ToString()
                    }, stoppingToken);
                }
                catch (Exception exception)
                {
                    _logger.LogDebug(exception, "Control Plane UI invalidation could not be delivered.");
                }
            }
        }
    }

    private static string Key(ControlPlaneChange change)
        => $"{change.Scope}|{change.ServiceId.Value}|{change.Environment.Value}|{change.ActionId}";
}
