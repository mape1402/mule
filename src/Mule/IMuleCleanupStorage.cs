namespace Mule;

public interface IMuleCleanupStorage
{
    Task<IReadOnlyCollection<MuleCleanupPartition>> ReadCleanupPartitionsAsync(
        CancellationToken cancellationToken = default);

    Task<int> CleanAsync(
        MuleCleanupRequest request,
        CancellationToken cancellationToken = default);
}
