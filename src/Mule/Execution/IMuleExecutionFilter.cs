namespace Mule.Execution;

public delegate ValueTask MuleExecutionDelegate(CancellationToken cancellationToken);

public interface IMuleExecutionFilter
{
    ValueTask ExecuteAsync(
        MuleExecutionFilterContext context,
        MuleExecutionDelegate next,
        CancellationToken cancellationToken);
}
