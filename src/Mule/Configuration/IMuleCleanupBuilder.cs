namespace Mule.Configuration;

public interface IMuleCleanupBuilder
{
    IMuleCleanupBuilder Disabled();

    IMuleCleanupBuilder Polling();

    IMuleCleanupBuilder Scheduled();

    IMuleCleanupBuilder Every(TimeSpan interval);

    IMuleCleanupBuilder WithBatchSize(int batchSize);

    IMuleCleanupBuilder WithMaxBatchesPerCycle(int maxBatches);

    IMuleCleanupBuilder YieldBetweenBatches(TimeSpan delay);

    IMuleCleanupBuilder Retain(DurableActionStatus status, TimeSpan retention);

    IMuleCleanupBuilder KeepForever(DurableActionStatus status);

    IMuleCleanupBuilder ForLane(string lane, Action<IMuleLaneCleanupBuilder> configure);
}

public interface IMuleLaneCleanupBuilder
{
    IMuleLaneCleanupBuilder Every(TimeSpan interval);

    IMuleLaneCleanupBuilder WithBatchSize(int batchSize);

    IMuleLaneCleanupBuilder WithMaxBatchesPerCycle(int maxBatches);

    IMuleLaneCleanupBuilder YieldBetweenBatches(TimeSpan delay);

    IMuleLaneCleanupBuilder Retain(DurableActionStatus status, TimeSpan retention);

    IMuleLaneCleanupBuilder KeepForever(DurableActionStatus status);
}
