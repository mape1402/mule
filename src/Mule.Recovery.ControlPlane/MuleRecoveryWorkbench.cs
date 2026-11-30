namespace Mule.Recovery.ControlPlane;

using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Microsoft.Extensions.Options;

internal sealed class MuleRecoveryWorkbench : IMuleRecoveryWorkbench
{
    private static readonly ContractType ReplayContract = ContractType.From("mule.replay-action.v1");
    private static readonly Regex VolatileIdentifier = new(
        @"\b(?:[0-9A-HJKMNP-TV-Z]{26}|[0-9A-F]{8}-[0-9A-F]{4}-[0-9A-F]{4}-[0-9A-F]{4}-[0-9A-F]{12}|[0-9A-F]{16,64})\b",
        RegexOptions.Compiled | RegexOptions.CultureInvariant | RegexOptions.IgnoreCase);
    private readonly IControlPlaneQueryService _queries;
    private readonly IControlPlaneCommandService _commands;
    private readonly MuleRecoveryWorkbenchOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly MuleRecoveryBatchStore _batches;

    public MuleRecoveryWorkbench(
        IControlPlaneQueryService queries,
        IControlPlaneCommandService commands,
        IOptions<MuleRecoveryWorkbenchOptions> options,
        TimeProvider timeProvider,
        MuleRecoveryBatchStore batches)
    {
        _queries = queries ?? throw new ArgumentNullException(nameof(queries));
        _commands = commands ?? throw new ArgumentNullException(nameof(commands));
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
        _batches = batches ?? throw new ArgumentNullException(nameof(batches));
    }

    public async ValueTask<MuleRecoveryPreview> PreviewAsync(
        MuleRecoveryQuery query,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        var take = Math.Clamp(query.Take, 1, Math.Max(1, _options.MaximumPreviewSize));
        var page = await _queries.GetActionsAsync(new ControlPlaneActionQuery(
            PageSize: take,
            Search: query.Search,
            Lane: query.Lane,
            ActionKey: query.ActionKey,
            ServiceId: query.ServiceId,
            Environment: query.Environment,
            OperationalStatus: ControlPlaneActionStatus.Failed)
        {
            SinceUtc = query.SinceUtc
        }, cancellationToken);
        var candidates = page.Items.Select(ToCandidate).ToArray();
        var groups = candidates
            .GroupBy(item => new { item.FailureFingerprint, item.ActionKey })
            .Select(group => new MuleRecoveryFailureGroup(
                group.Key.FailureFingerprint,
                group.Key.ActionKey,
                NormalizeFingerprintError(group.First().Error),
                group.Count()))
            .OrderByDescending(group => group.Count)
            .ThenBy(group => group.ActionKey.Value, StringComparer.Ordinal)
            .ToArray();
        return new MuleRecoveryPreview(
            page.TotalCount,
            candidates.Length,
            candidates.Count(item => item.Eligible),
            candidates,
            groups);
    }

    public async ValueTask<MuleRecoveryBatch> ExecuteAsync(
        MuleRecoveryBatchRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (request.ActionIds == null || request.ActionIds.Count == 0)
            throw new ArgumentException("At least one action is required.", nameof(request));
        if (request.ActionIds.Count > Math.Max(1, _options.MaximumBatchSize))
            throw new ArgumentOutOfRangeException(nameof(request), "The recovery batch exceeds the configured maximum.");
        if (string.IsNullOrWhiteSpace(request.RequestedBy))
            throw new ArgumentException("RequestedBy is required.", nameof(request));

        var items = new List<MuleRecoveryBatchItem>();
        foreach (var actionId in request.ActionIds.Distinct())
        {
            cancellationToken.ThrowIfCancellationRequested();
            var action = await _queries.GetActionAsync(actionId, cancellationToken);
            var rejection = GetIneligibleReason(action, request.AllowParallelReplay);
            if (rejection != null)
            {
                items.Add(new(actionId, null, MuleRecoveryBatchItemStatus.Rejected, rejection));
                continue;
            }

            var replay = new ReplayActionCommand(
                actionId,
                Ulid.NewUlid(),
                request.RequestedBy,
                request.Reason,
                request.ScheduleOnUtc,
                request.AllowParallelReplay);
            var command = await _commands.ScheduleAsync(new ControlPlaneCommandEnvelope
            {
                CommandId = Ulid.NewUlid(),
                Kind = ControlPlaneCommandKind.ReplayAction,
                ServiceId = action.ServiceId,
                Environment = action.Environment,
                PayloadType = ReplayContract,
                Payload = JsonSerializer.SerializeToUtf8Bytes(replay),
                CreatedOnUtc = _timeProvider.GetUtcNow(),
                RequestedBy = request.RequestedBy,
                Reason = request.Reason
            }, cancellationToken);
            items.Add(new(actionId, command.CommandId, MuleRecoveryBatchItemStatus.Queued, "Replay command queued."));
        }

        var batch = new MuleRecoveryBatch(
            Ulid.NewUlid(),
            request.RequestedBy,
            request.Reason,
            _timeProvider.GetUtcNow(),
            items);
        _batches.Set(batch);
        return batch;
    }

    public async ValueTask<MuleRecoveryBatch> GetBatchAsync(
        Ulid batchId,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!_batches.TryGet(batchId, out var batch)) return null;
        var items = new List<MuleRecoveryBatchItem>(batch.Items.Count);
        foreach (var item in batch.Items)
        {
            if (item.CommandId is not { } commandId)
            {
                items.Add(item);
                continue;
            }
            var result = await _commands.GetResultAsync(commandId, cancellationToken);
            items.Add(result == null
                ? item
                : item with
                {
                    Status = result.Status == ControlPlaneCommandStatus.Completed
                        ? MuleRecoveryBatchItemStatus.Completed
                        : MuleRecoveryBatchItemStatus.Failed,
                    Message = result.Message ?? result.ErrorCode ?? result.Status.ToString()
                });
        }
        var updated = batch with { Items = items };
        _batches.Set(updated);
        return updated;
    }

    public async ValueTask<IReadOnlyCollection<MuleRecoveryBatch>> GetRecentBatchesAsync(
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var batches = _batches.GetRecent();
        var refreshed = new List<MuleRecoveryBatch>(batches.Count);
        foreach (var batch in batches)
            refreshed.Add(await GetBatchAsync(batch.BatchId, cancellationToken));
        return refreshed;
    }

    private static MuleRecoveryCandidate ToCandidate(ControlPlaneActionSummary action)
    {
        var reason = GetIneligibleReason(action, false);
        var normalizedError = NormalizeError(action.LastError);
        return new(
            action.ActionId,
            action.ServiceId,
            action.Environment,
            action.InstanceId,
            action.ActionKey,
            action.Lane,
            action.TraceId,
            action.CorrelationId,
            action.Attempts,
            normalizedError,
            Fingerprint(action.ActionKey, NormalizeFingerprintError(normalizedError)),
            action.TerminalOnUtc ?? action.UpdatedOnUtc,
            reason == null,
            reason,
            action.ReplayActionId);
    }

    private static string GetIneligibleReason(ControlPlaneActionSummary action, bool allowParallelReplay)
    {
        if (action == null) return "Action not found.";
        if (action.OperationalStatus != ControlPlaneActionStatus.Failed) return "Only failed actions can be replayed.";
        if (!allowParallelReplay && action.ReplayActionId != null) return "A replay already exists for this action.";
        return null;
    }

    private static string NormalizeError(string error)
    {
        if (string.IsNullOrWhiteSpace(error)) return "Unknown failure";
        var firstLine = error.Replace("\r", string.Empty, StringComparison.Ordinal).Split('\n')[0].Trim();
        return firstLine.Length <= 512 ? firstLine : firstLine[..512];
    }

    private static string Fingerprint(ActionKey actionKey, string error)
    {
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes($"{actionKey.Value}\n{error}"));
        return Convert.ToHexString(bytes.AsSpan(0, 8)).ToLowerInvariant();
    }

    private static string NormalizeFingerprintError(string error)
        => VolatileIdentifier.Replace(error, "<id>");

}
