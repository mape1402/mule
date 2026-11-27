namespace Mule.Results;

using Microsoft.Extensions.DependencyInjection;

public static class MuleActionResultExtensions
{
    public static ValueTask<MuleActionProgress> ReportProgressAsync<TProgress>(
        this MuleActionContext context,
        TProgress progress,
        Action<MuleProgressOptions> configure = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        return context.Services.GetRequiredService<IMuleResultReporter>()
            .ReportProgressAsync(context, progress, configure, cancellationToken);
    }

    public static ValueTask SetResultAsync<TResult>(
        this MuleActionContext context,
        TResult result,
        Action<MuleResultOptions> configure = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        return context.Services.GetRequiredService<IMuleResultReporter>()
            .SetResultAsync(context, result, configure, cancellationToken);
    }
}
