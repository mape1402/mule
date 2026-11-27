namespace Mule.Results;

public interface IMuleResultReporter
{
    ValueTask<MuleActionProgress> ReportProgressAsync<TProgress>(
        MuleActionContext context,
        TProgress progress,
        Action<MuleProgressOptions> configure = null,
        CancellationToken cancellationToken = default);

    ValueTask SetResultAsync<TResult>(
        MuleActionContext context,
        TResult result,
        Action<MuleResultOptions> configure = null,
        CancellationToken cancellationToken = default);
}
