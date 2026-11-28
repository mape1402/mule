namespace Mule.ExecutionPlans;

using System.Threading.Channels;

internal sealed class MuleExecutionPlanSignal
{
    private readonly Channel<Ulid> _channel = Channel.CreateUnbounded<Ulid>(new UnboundedChannelOptions
    {
        SingleReader = true,
        AllowSynchronousContinuations = false
    });

    public void Pulse(Ulid planId)
    {
        if (planId != Ulid.Empty) _channel.Writer.TryWrite(planId);
    }

    public async ValueTask<Ulid?> WaitAsync(TimeSpan timeout, CancellationToken cancellationToken)
    {
        using var delay = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        delay.CancelAfter(timeout <= TimeSpan.Zero ? TimeSpan.FromSeconds(30) : timeout);
        try
        {
            return await _channel.Reader.ReadAsync(delay.Token);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            return null;
        }
    }
}
