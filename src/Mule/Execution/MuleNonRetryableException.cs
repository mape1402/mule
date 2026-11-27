namespace Mule.Execution;

public class MuleNonRetryableException : Exception
{
    public MuleNonRetryableException(string message)
        : base(message)
    {
    }

    public MuleNonRetryableException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}

public sealed class MuleDeadlineExceededException : MuleNonRetryableException
{
    public MuleDeadlineExceededException(Ulid actionId, DateTimeOffset deadlineOnUtc)
        : base($"Mule action '{actionId}' exceeded its deadline '{deadlineOnUtc:O}'.")
    {
        ActionId = actionId;
        DeadlineOnUtc = deadlineOnUtc;
    }

    public Ulid ActionId { get; }

    public DateTimeOffset DeadlineOnUtc { get; }
}
