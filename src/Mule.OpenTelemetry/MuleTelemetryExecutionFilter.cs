namespace Mule.OpenTelemetry;

using System.Diagnostics;
using Mule.Execution;

internal sealed class MuleTelemetryExecutionFilter : IMuleExecutionFilter
{
    private readonly MuleTelemetryInstrumentation _telemetry;
    private readonly TimeProvider _timeProvider;

    public MuleTelemetryExecutionFilter(
        MuleTelemetryInstrumentation telemetry,
        TimeProvider timeProvider)
    {
        _telemetry = telemetry ?? throw new ArgumentNullException(nameof(telemetry));
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
    }

    public async ValueTask ExecuteAsync(
        MuleExecutionFilterContext context,
        MuleExecutionDelegate next,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(next);
        var tags = MuleTelemetryTags.For(context.Action, _telemetry.Options);
        var parent = MuleTelemetryTags.Parent(context.Action);
        using var activity = _telemetry.Activities.StartActivity(
            "mule.action.execute",
            ActivityKind.Consumer,
            parent,
            tags);
        var started = Stopwatch.GetTimestamp();
        _telemetry.Attempts.Add(1, tags);
        _telemetry.Active.Add(1, tags);
        var queueDelay = _timeProvider.GetUtcNow() - context.Action.CreatedOnUtc;
        _telemetry.QueueDelay.Record(Math.Max(0, queueDelay.TotalMilliseconds), tags);
        var outcome = "completed";
        try
        {
            await next(cancellationToken);
            if (context.IsDeferred) outcome = "deferred";
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            outcome = "cancelled";
            activity?.SetTag("mule.outcome", outcome);
            throw;
        }
        catch (Exception exception)
        {
            outcome = "failed";
            activity?.SetStatus(ActivityStatusCode.Error, exception.Message);
            if (_telemetry.Options.RecordExceptionDetails)
            {
                activity?.SetTag("exception.type", exception.GetType().FullName);
                activity?.SetTag("exception.message", exception.Message);
                activity?.SetTag("exception.stacktrace", exception.ToString());
            }
            throw;
        }
        finally
        {
            activity?.SetTag("mule.outcome", outcome);
            var duration = Stopwatch.GetElapsedTime(started).TotalMilliseconds;
            tags.Add("mule.outcome", outcome);
            _telemetry.Duration.Record(duration, tags);
            _telemetry.Active.Add(-1, tags);
        }
    }
}
