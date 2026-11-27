namespace Mule;

public sealed record MuleCleanupRequest(
    string Lane,
    DurableActionStatus Status,
    DateTimeOffset OlderThanUtc,
    int BatchSize);
