namespace Mule.CrowCast;

using global::CrowCast.Messaging;
using Microsoft.Extensions.Options;
using Mule.Dispatching;

internal sealed class CrowCastPendingWorkHandler : ICrowCastMessageHandler<MulePendingWorkBatchV1>
{
    private readonly IMulePendingWorkActivator _activator;
    private readonly MuleCrowCastOptions _options;

    public CrowCastPendingWorkHandler(
        IMulePendingWorkActivator activator,
        IOptions<MuleCrowCastOptions> options)
    {
        _activator = activator ?? throw new ArgumentNullException(nameof(activator));
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
    }

    public ValueTask HandleAsync(
        CrowCastMessageContext<MulePendingWorkBatchV1> context,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!string.Equals(
                context.Message.StorageNamespace,
                _options.StorageNamespace,
                StringComparison.Ordinal) ||
            context.Message.Items == null)
            return ValueTask.CompletedTask;

        foreach (var item in context.Message.Items)
        {
            if (item == null || !Ulid.TryParse(item.ActionId, out var actionId))
                continue;

            var lane = string.IsNullOrWhiteSpace(item.Lane) ? MuleSettings.DefaultLane : item.Lane;
            var reason = Enum.IsDefined(typeof(MulePendingWorkReason), item.Reason)
                ? (MulePendingWorkReason)item.Reason
                : MulePendingWorkReason.ReplicaRecovery;
            _activator.TryActivate(new MulePendingWork(
                actionId,
                lane,
                item.AvailableOnUtc,
                reason));
        }

        return ValueTask.CompletedTask;
    }
}
