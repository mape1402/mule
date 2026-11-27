namespace Mule.Enqueue;

public interface IMuleEnqueueFilter
{
    ValueTask ApplyAsync(MuleEnqueueFilterContext context, CancellationToken cancellationToken);
}
