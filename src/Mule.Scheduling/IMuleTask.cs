namespace Mule.Scheduling;

public interface IMuleTask
{
    static abstract MuleTaskKey Key { get; }

    ValueTask ExecuteAsync(MuleTaskContext context, CancellationToken cancellationToken);
}

public interface IMuleTask<TRequest>
{
    static abstract MuleTaskKey Key { get; }

    ValueTask ExecuteAsync(MuleTaskContext<TRequest> context, CancellationToken cancellationToken);
}
