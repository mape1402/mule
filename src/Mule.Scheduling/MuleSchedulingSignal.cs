namespace Mule.Scheduling;

using System.Threading.Channels;

internal sealed class MuleSchedulingSignal
{
    private readonly Channel<bool> _channel = Channel.CreateBounded<bool>(new BoundedChannelOptions(1)
    {
        FullMode = BoundedChannelFullMode.DropWrite,
        SingleReader = false,
        SingleWriter = false
    });

    public void Signal() => _channel.Writer.TryWrite(true);

    public async ValueTask WaitAsync(DateTimeOffset? dueOnUtc, TimeProvider timeProvider, CancellationToken cancellationToken)
    {
        if (dueOnUtc == null)
        {
            await _channel.Reader.ReadAsync(cancellationToken);
            return;
        }

        var delay = dueOnUtc.Value - timeProvider.GetUtcNow();
        if (delay <= TimeSpan.Zero) return;
        using var due = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var signal = _channel.Reader.ReadAsync(due.Token).AsTask();
        var timer = Task.Delay(delay, timeProvider, due.Token);
        await Task.WhenAny(signal, timer);
        await due.CancelAsync();
    }
}
