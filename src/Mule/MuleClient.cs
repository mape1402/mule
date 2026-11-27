namespace Mule;

using System.Text.Json;
using Mule.Dispatching;
using Mule.Enqueue;
using Mule.Lifecycle;

internal sealed class MuleClient : IMuleClient
{
    private readonly IMuleStorage _storage;
    private readonly IMuleSerializer _serializer;
    private readonly IMulePayloadPipeline _payloadPipeline;
    private readonly IMuleCommitNotifier _commitNotifier;
    private readonly IMuleLifecycleObserver _lifecycle;
    private readonly IReadOnlyCollection<IMuleEnqueueFilter> _enqueueFilters;

    public MuleClient(
        IMuleStorage storage,
        IMuleSerializer serializer,
        IMuleCommitNotifier commitNotifier,
        IMuleLifecycleObserver lifecycle = null,
        IMulePayloadPipeline payloadPipeline = null,
        IEnumerable<IMuleEnqueueFilter> enqueueFilters = null)
    {
        _storage = storage ?? throw new ArgumentNullException(nameof(storage));
        _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        _payloadPipeline = payloadPipeline ?? new DefaultMulePayloadPipeline(_serializer);
        _commitNotifier = commitNotifier ?? throw new ArgumentNullException(nameof(commitNotifier));
        _lifecycle = lifecycle ?? new NullMuleLifecycleObserver();
        _enqueueFilters = enqueueFilters?.ToArray() ?? Array.Empty<IMuleEnqueueFilter>();
    }

    public ValueTask<Ulid> EnqueueAsync<TPayload>(
        ActionKey key,
        TPayload payload,
        CancellationToken cancellationToken = default)
        => EnqueueAsync(key, payload, null, cancellationToken);

    public async ValueTask<Ulid> EnqueueAsync<TPayload>(
        ActionKey key,
        TPayload payload,
        Action<EnqueueOptions> configure,
        CancellationToken cancellationToken = default)
    {
        var ids = await EnqueueManyAsync(
            [MuleIntent.For(key, payload, configure)],
            cancellationToken);

        return ids.Single();
    }

    public async ValueTask<IReadOnlyCollection<Ulid>> EnqueueManyAsync(
        IEnumerable<MuleIntent> intents,
        CancellationToken cancellationToken = default)
    {
        if (intents == null)
            throw new ArgumentNullException(nameof(intents));

        var actionTasks = intents.Select(intent => CreateActionAsync(intent, cancellationToken).AsTask());
        var actions = await Task.WhenAll(actionTasks);

        if (actions.Length == 0)
            return Array.Empty<Ulid>();

        await _storage.AddRangeAsync(actions, cancellationToken);
        await _storage.SaveChangesAsync(cancellationToken);

        var actionIds = new List<Ulid>(actions.Length);
        foreach (var action in actions)
        {
            var actionId = action.Id;
            if (!string.IsNullOrWhiteSpace(action.DeduplicationKey))
                actionId = await _storage.FindByDeduplicationKeyAsync(action.Key, action.DeduplicationKey, cancellationToken)
                    ?? action.Id;

            actionIds.Add(actionId);
            await _commitNotifier.NotifySavedAsync(actionId, action.Lane, cancellationToken);
            await _lifecycle.OnEventAsync(new MuleLifecycleEvent
            {
                Kind = MuleLifecycleEventKind.ActionCreated,
                ActionId = actionId,
                ActionKey = action.Key,
                Lane = action.Lane,
                CorrelationId = action.CorrelationId,
                OccurredOnUtc = action.CreatedOnUtc,
                Payload = new { action.PayloadType, action.Metadata },
                Metadata = MuleTraceContext.Deserialize(action.Metadata)
            }, cancellationToken);
        }

        return actionIds;
    }

    private async ValueTask<DurableAction> CreateActionAsync(
        MuleIntent intent,
        CancellationToken cancellationToken)
    {
        if (intent == null)
            throw new ArgumentException("Intent collection cannot contain null values.", nameof(intent));

        if (string.IsNullOrWhiteSpace(intent.Key.Value))
            throw new ArgumentException("Action key must be provided.", nameof(intent));

        if (intent.Payload == null)
            throw new ArgumentException("Intent payload must be provided.", nameof(intent));

        var options = new EnqueueOptions();
        intent.Configure?.Invoke(options);
        var filterContext = new MuleEnqueueFilterContext(intent.Key, intent.Payload, options);
        foreach (var filter in _enqueueFilters)
            await filter.ApplyAsync(filterContext, cancellationToken);
        var metadata = new Dictionary<string, string>(
            MuleTraceContext.Capture(options.Metadata, options.TraceContext),
            StringComparer.OrdinalIgnoreCase);
        var serialized = await _payloadPipeline.SerializeAsync(
            intent.Key,
            intent.Payload,
            options.PayloadVersion,
            cancellationToken);
        if (options.Tenant is { } tenant)
            metadata[MuleMetadata.Tenant] = tenant.Value;
        if (options.Resource is { } resource)
            metadata[MuleMetadata.Resource] = resource.Value;
        metadata[MuleMetadata.PayloadVersion] = serialized.Version.ToString(System.Globalization.CultureInfo.InvariantCulture);
        if (options.DeadlineOnUtc is { } deadline)
            metadata[MuleMetadata.Deadline] = deadline.ToUniversalTime().ToString("O", System.Globalization.CultureInfo.InvariantCulture);

        return new DurableAction
        {
            Key = intent.Key,
            Lane = string.IsNullOrWhiteSpace(options.Lane) ? MuleSettings.DefaultLane : options.Lane,
            Payload = serialized.Content,
            PayloadType = serialized.Type,
            PayloadVersion = serialized.Version,
            Tenant = options.Tenant,
            Resource = options.Resource,
            DeadlineOnUtc = options.DeadlineOnUtc,
            Metadata = metadata.Count == 0 ? null : JsonSerializer.Serialize(metadata),
            CorrelationId = options.CorrelationId,
            DeduplicationKey = options.DeduplicationKey,
            Status = DurableActionStatus.Pending,
            CreatedOnUtc = DateTimeOffset.UtcNow
        };
    }
}
