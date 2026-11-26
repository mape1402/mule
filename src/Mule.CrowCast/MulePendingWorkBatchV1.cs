namespace Mule.CrowCast;

internal sealed record MulePendingWorkBatchV1(
    string StorageNamespace,
    IReadOnlyCollection<MulePendingWorkItemV1> Items);

internal sealed record MulePendingWorkItemV1(
    string ActionId,
    string Lane,
    DateTimeOffset AvailableOnUtc,
    int Reason);
