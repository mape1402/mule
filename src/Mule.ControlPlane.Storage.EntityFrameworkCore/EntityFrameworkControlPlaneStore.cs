namespace Mule.ControlPlane.Storage.EntityFrameworkCore;

using System.Diagnostics;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Server;

internal sealed class EntityFrameworkControlPlaneStore : IControlPlaneServerStore, IControlPlaneQueryService
{
    private readonly ControlPlaneDbContext _db;
    private readonly MuleControlPlaneServerOptions _options;
    private readonly TimeProvider _timeProvider;

    public EntityFrameworkControlPlaneStore(
        ControlPlaneDbContext db,
        IOptions<MuleControlPlaneServerOptions> options,
        TimeProvider timeProvider)
    {
        _db = db ?? throw new ArgumentNullException(nameof(db));
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
    }

    public async ValueTask<ControlPlaneEventAck> IngestAsync(
        ControlPlaneAgentIdentity agent,
        IReadOnlyCollection<ControlPlaneEventEnvelope> events,
        CancellationToken cancellationToken = default)
    {
        try
        {
            return await IngestCoreAsync(agent, events, cancellationToken);
        }
        catch (DbUpdateException)
        {
            _db.ChangeTracker.Clear();
            return await IngestCoreAsync(agent, events, cancellationToken);
        }
    }

    private async ValueTask<ControlPlaneEventAck> IngestCoreAsync(
        ControlPlaneAgentIdentity agent,
        IReadOnlyCollection<ControlPlaneEventEnvelope> events,
        CancellationToken cancellationToken)
    {
        var ids = events.Select(x => x.EventId).Distinct().ToArray();
        var existing = await _db.Events.AsNoTracking()
            .Where(x => ids.Contains(x.EventId))
            .Select(x => x.EventId)
            .ToListAsync(cancellationToken);
        var existingSet = existing.ToHashSet();
        var additions = events.Where(x => !existingSet.Contains(x.EventId))
            .OrderBy(x => x.Sequence)
            .ToArray();

        var actionIds = additions.Where(x => x.ActionId != Ulid.Empty).Select(x => x.ActionId).Distinct().ToArray();
        var service = agent.ServiceId.Value;
        var environment = agent.Environment.Value;
        var projections = await _db.Actions
            .Where(x => x.ServiceId == service && x.Environment == environment && actionIds.Contains(x.ActionId))
            .ToDictionaryAsync(x => x.ActionId, cancellationToken);
        var buckets = new Dictionary<DateTimeOffset, ControlPlaneActivityBucket>();

        foreach (var envelope in additions)
        {
            await _db.Events.AddAsync(ToRecord(envelope), cancellationToken);
            if (envelope.ActionId != Ulid.Empty)
                ApplyProjection(envelope, projections, service, environment);
            await ApplyActivityAsync(envelope, buckets, service, environment, cancellationToken);
        }

        await UpsertAgentAsync(new ControlPlaneHeartbeat
        {
            Agent = agent,
            SentOnUtc = additions.LastOrDefault()?.OccurredOnUtc ?? _timeProvider.GetUtcNow(),
            LastAcknowledgedSequence = events.Max(x => x.Sequence)
        }, cancellationToken);
        await _db.SaveChangesAsync(cancellationToken);

        var accepted = ids;
        return new ControlPlaneEventAck
        {
            AcceptedEventIds = accepted,
            ContiguousSequence = GetContiguousSequence(events)
        };
    }

    public async ValueTask RecordHeartbeatAsync(ControlPlaneHeartbeat heartbeat, CancellationToken cancellationToken = default)
    {
        try
        {
            await UpsertAgentAsync(heartbeat, cancellationToken);
            await _db.SaveChangesAsync(cancellationToken);
        }
        catch (DbUpdateException)
        {
            _db.ChangeTracker.Clear();
            await UpsertAgentAsync(heartbeat, cancellationToken);
            await _db.SaveChangesAsync(cancellationToken);
        }
    }

    public async ValueTask<ControlPlaneCommandEnvelope> AddCommandAsync(
        ControlPlaneCommandEnvelope command,
        CancellationToken cancellationToken = default)
    {
        var existing = await _db.Commands.AsNoTracking().SingleOrDefaultAsync(x => x.CommandId == command.CommandId, cancellationToken);
        if (existing != null)
            return ToEnvelope(existing);

        var record = new ControlPlaneCommandRecord
        {
            CommandId = command.CommandId,
            ConcurrencyToken = Ulid.NewUlid(),
            ContractVersion = command.ContractVersion,
            Kind = command.Kind,
            ServiceId = command.ServiceId.Value,
            Environment = command.Environment.Value,
            TargetInstanceId = command.TargetInstanceId?.Value,
            PayloadType = command.PayloadType.Value,
            PayloadVersion = command.PayloadVersion,
            Payload = command.Payload.ToArray(),
            CreatedOnUtc = command.CreatedOnUtc,
            ExpiresOnUtc = command.ExpiresOnUtc,
            RequestedBy = command.RequestedBy,
            Reason = command.Reason,
            Status = ControlPlaneCommandStatus.Pending
        };
        await _db.Commands.AddAsync(record, cancellationToken);
        try
        {
            await _db.SaveChangesAsync(cancellationToken);
        }
        catch (DbUpdateException)
        {
            _db.ChangeTracker.Clear();
            var persisted = await _db.Commands.AsNoTracking()
                .SingleOrDefaultAsync(x => x.CommandId == command.CommandId, cancellationToken);
            if (persisted == null) throw;
            return ToEnvelope(persisted);
        }
        return command;
    }

    public async ValueTask<IReadOnlyCollection<ControlPlaneCommandEnvelope>> ClaimCommandsAsync(
        ControlPlaneAgentIdentity agent,
        int batchSize,
        DateTimeOffset now,
        CancellationToken cancellationToken = default)
    {
        var service = agent.ServiceId.Value;
        var environment = agent.Environment.Value;
        var instance = agent.InstanceId.Value;
        var expiredIds = await _db.Commands.AsNoTracking()
            .Where(x => x.ServiceId == service && x.Environment == environment
                && (x.Status == ControlPlaneCommandStatus.Pending || x.Status == ControlPlaneCommandStatus.Dispatched)
                && x.ExpiresOnUtc != null && x.ExpiresOnUtc <= now)
            .Select(x => x.CommandId)
            .ToListAsync(cancellationToken);
        foreach (var id in expiredIds)
            await TryExpireCommandAsync(id, now, cancellationToken);

        var candidateIds = await _db.Commands.AsNoTracking()
            .Where(x => x.ServiceId == service && x.Environment == environment
                && (x.Status == ControlPlaneCommandStatus.Pending
                    || (x.Status == ControlPlaneCommandStatus.Dispatched && x.LeaseExpiresOnUtc <= now))
                && (x.ExpiresOnUtc == null || x.ExpiresOnUtc > now)
                && (x.TargetInstanceId == null || x.TargetInstanceId == instance))
            .OrderBy(x => x.CreatedOnUtc)
            .Select(x => x.CommandId)
            .Take(Math.Max(1, batchSize))
            .ToListAsync(cancellationToken);
        var claimed = new List<ControlPlaneCommandEnvelope>(candidateIds.Count);
        foreach (var id in candidateIds)
        {
            var command = await _db.Commands.SingleOrDefaultAsync(x => x.CommandId == id, cancellationToken);
            if (command == null || !CanClaim(command, instance, now))
                continue;
            command.Status = ControlPlaneCommandStatus.Dispatched;
            command.DispatchedInstanceId = instance;
            command.DispatchedOnUtc = now;
            command.LeaseExpiresOnUtc = now.Add(Normalize(_options.CommandLeaseDuration, TimeSpan.FromMinutes(1)));
            command.DispatchToken = Ulid.NewUlid();
            command.ConcurrencyToken = Ulid.NewUlid();
            try
            {
                await _db.SaveChangesAsync(cancellationToken);
                claimed.Add(ToEnvelope(command));
                _db.Entry(command).State = EntityState.Detached;
            }
            catch (DbUpdateConcurrencyException)
            {
                _db.ChangeTracker.Clear();
            }
        }
        return claimed;
    }

    public async ValueTask RecordCommandResultAsync(ControlPlaneCommandResult result, CancellationToken cancellationToken = default)
    {
        var command = await _db.Commands.SingleOrDefaultAsync(x => x.CommandId == result.CommandId, cancellationToken);
        if (command == null)
            return;
        if (IsTerminal(command.Status))
            return;
        if (command.Status != ControlPlaneCommandStatus.Dispatched
            || command.DispatchToken == Ulid.Empty
            || command.DispatchToken != result.DispatchToken)
            return;

        command.Status = result.Status;
        command.ResultOnUtc = result.OccurredOnUtc;
        command.ErrorCode = result.ErrorCode;
        command.ResultMessage = result.Message;
        command.ResultPayload = result.Payload.ToArray();
        command.DispatchedInstanceId ??= result.Agent.InstanceId.Value;
        command.LeaseExpiresOnUtc = null;
        command.ConcurrencyToken = Ulid.NewUlid();
        try
        {
            await _db.SaveChangesAsync(cancellationToken);
        }
        catch (DbUpdateConcurrencyException)
        {
            _db.ChangeTracker.Clear();
        }
    }

    public async ValueTask<ControlPlaneCommandResult> GetCommandResultAsync(Ulid commandId, CancellationToken cancellationToken = default)
    {
        var command = await _db.Commands.AsNoTracking().SingleOrDefaultAsync(x => x.CommandId == commandId, cancellationToken);
        if (command == null || command.ResultOnUtc == null)
            return null;
        return new ControlPlaneCommandResult
        {
            CommandId = command.CommandId,
            Status = command.Status,
            Agent = new ControlPlaneAgentIdentity
            {
                ServiceId = ServiceId.From(command.ServiceId),
                Environment = EnvironmentId.From(command.Environment),
                InstanceId = InstanceId.From(command.DispatchedInstanceId ?? command.TargetInstanceId ?? "unknown")
            },
            OccurredOnUtc = command.ResultOnUtc.Value,
            ErrorCode = command.ErrorCode,
            Message = command.ResultMessage,
            Payload = command.ResultPayload ?? Array.Empty<byte>(),
            DispatchToken = command.DispatchToken
        };
    }

    public async ValueTask<ControlPlaneActionPage> GetActionsAsync(ControlPlaneActionQuery query, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        var source = _db.Actions.AsNoTracking().AsQueryable();
        if (query.ServiceId is { } service) source = source.Where(x => x.ServiceId == service.Value);
        if (query.Environment is { } environment) source = source.Where(x => x.Environment == environment.Value);
        if (query.SinceUtc is { } sinceUtc) source = source.Where(x => x.CreatedOnUtc >= sinceUtc);
        if (query.Status is { } status) source = source.Where(x => x.Status == status);
        if (query.Tenant is { } tenant) source = source.Where(x => x.Tenant == tenant.Value);
        if (query.Resource is { } resource) source = source.Where(x => x.Resource == resource.Value);
        if (query.OperationalStatus is { } operationalStatus)
        {
            if (operationalStatus == ControlPlaneActionStatus.Replayed)
            {
                source = source.Where(x => x.ReplayActionId != null);
            }
            else
            {
                var durableStatus = (DurableActionStatus)(int)operationalStatus;
                source = source.Where(x => x.Status == durableStatus);
                if (operationalStatus == ControlPlaneActionStatus.Failed)
                    source = source.Where(x => x.ReplayActionId == null);
            }
        }
        if (!string.IsNullOrWhiteSpace(query.Lane)) source = source.Where(x => x.Lane == query.Lane);
        if (!string.IsNullOrWhiteSpace(query.ActionKey)) source = source.Where(x => x.ActionKey == query.ActionKey);
        if (!string.IsNullOrWhiteSpace(query.Search))
        {
            var search = query.Search.Trim();
            var hasActionId = Ulid.TryParse(search, out var actionId);
            var metadataMatches = _db.Events.AsNoTracking()
                .Where(x => x.Metadata != null && x.Metadata.Contains(search))
                .Select(x => x.ActionId);
            source = source.Where(x => x.ServiceId.Contains(search)
                || (x.InstanceId != null && x.InstanceId.Contains(search))
                || x.ActionKey.Contains(search)
                || (x.CorrelationId != null && x.CorrelationId.Contains(search))
                || (x.Tenant != null && x.Tenant.Contains(search))
                || (x.Resource != null && x.Resource.Contains(search))
                || (x.LastError != null && x.LastError.Contains(search))
                || metadataMatches.Contains(x.ActionId)
                || (hasActionId && (x.ActionId == actionId
                    || x.ReplayOfActionId == actionId
                    || x.ReplayRootActionId == actionId
                    || x.ReplayActionId == actionId)));
        }

        var count = await source.LongCountAsync(cancellationToken);
        source = query.Descending ? source.OrderByDescending(x => x.UpdatedOnUtc) : source.OrderBy(x => x.UpdatedOnUtc);
        var page = Math.Max(1, query.Page);
        var size = Math.Clamp(query.PageSize, 1, 200);
        var items = await source.Skip((page - 1) * size).Take(size).ToListAsync(cancellationToken);
        var traceIds = await GetTraceIdsAsync(items, cancellationToken);
        return new ControlPlaneActionPage(
            items.Select(item => ToSummary(item, traceIds.GetValueOrDefault(item.ActionId))).ToArray(),
            count,
            page,
            size);
    }

    public async ValueTask<ControlPlaneActionSummary> GetActionAsync(Ulid actionId, CancellationToken cancellationToken = default)
    {
        var item = await _db.Actions.AsNoTracking().OrderByDescending(x => x.UpdatedOnUtc)
            .FirstOrDefaultAsync(x => x.ActionId == actionId, cancellationToken);
        if (item == null)
            return null;

        var traceIds = await GetTraceIdsAsync([item], cancellationToken);
        return ToSummary(item, traceIds.GetValueOrDefault(item.ActionId));
    }

    public async ValueTask<IReadOnlyCollection<ControlPlaneEventEnvelope>> GetActionEventsAsync(
        Ulid actionId,
        CancellationToken cancellationToken = default)
    {
        var events = await _db.Events.AsNoTracking().Where(x => x.ActionId == actionId)
            .OrderBy(x => x.OccurredOnUtc).ThenBy(x => x.Sequence).ToListAsync(cancellationToken);
        return events.Select(ToEnvelope).ToArray();
    }

    public ValueTask<ControlPlaneDashboardSnapshot> GetDashboardAsync(
        ServiceId? serviceId = null,
        EnvironmentId? environment = null,
        CancellationToken cancellationToken = default)
        => GetDashboardCoreAsync(serviceId, environment, null, cancellationToken);

    public ValueTask<ControlPlaneDashboardSnapshot> GetDashboardAsync(
        ServiceId? serviceId,
        EnvironmentId? environment,
        DateTimeOffset sinceUtc,
        CancellationToken cancellationToken = default)
        => GetDashboardCoreAsync(serviceId, environment, sinceUtc, cancellationToken);

    private async ValueTask<ControlPlaneDashboardSnapshot> GetDashboardCoreAsync(
        ServiceId? serviceId,
        EnvironmentId? environment,
        DateTimeOffset? sinceUtc,
        CancellationToken cancellationToken)
    {
        var actions = _db.Actions.AsNoTracking().AsQueryable();
        var agents = _db.Agents.AsNoTracking().AsQueryable();
        var activity = _db.Activity.AsNoTracking().AsQueryable();
        if (serviceId is { } service)
        {
            actions = actions.Where(x => x.ServiceId == service.Value);
            agents = agents.Where(x => x.ServiceId == service.Value);
            activity = activity.Where(x => x.ServiceId == service.Value);
        }
        if (environment is { } environmentId)
        {
            actions = actions.Where(x => x.Environment == environmentId.Value);
            agents = agents.Where(x => x.Environment == environmentId.Value);
            activity = activity.Where(x => x.Environment == environmentId.Value);
        }
        if (sinceUtc is { } since)
            actions = actions.Where(x => x.CreatedOnUtc >= since);

        var status = await actions.GroupBy(x => x.Status).Select(x => new { x.Key, Count = x.LongCount() }).ToListAsync(cancellationToken);
        var lanes = await actions.Where(x => x.Status == DurableActionStatus.Pending || x.Status == DurableActionStatus.Locked)
            .GroupBy(x => x.Lane).Select(x => new { x.Key, Count = x.LongCount() }).ToListAsync(cancellationToken);
        var failures = await actions.Where(x => x.Status == DurableActionStatus.Failed && x.ReplayActionId == null)
            .GroupBy(x => x.ActionKey).Select(x => new { x.Key, Count = x.LongCount() }).ToListAsync(cancellationToken);
        var now = _timeProvider.GetUtcNow();
        var connectedSince = now.Subtract(Normalize(_options.AgentOfflineAfter, TimeSpan.FromMinutes(2)));
        var connected = await agents.LongCountAsync(x => x.LastSeenOnUtc >= connectedSince, cancellationToken);
        var activitySince = sinceUtc ?? now.AddHours(-24);
        var activityWindow = now - activitySince;
        var rangeTolerance = TimeSpan.FromMinutes(1);
        var bucketSize = sinceUtc == null
            ? TimeSpan.FromMinutes(1)
            : activityWindow <= TimeSpan.FromHours(1) + rangeTolerance ? TimeSpan.FromMinutes(5)
            : activityWindow <= TimeSpan.FromHours(3) + rangeTolerance ? TimeSpan.FromMinutes(15)
            : activityWindow <= TimeSpan.FromHours(6) + rangeTolerance ? TimeSpan.FromMinutes(30)
            : activityWindow <= TimeSpan.FromDays(2) ? TimeSpan.FromHours(1)
            : activityWindow <= TimeSpan.FromDays(8) ? TimeSpan.FromHours(6)
            : TimeSpan.FromDays(1);
        var points = new SortedDictionary<DateTimeOffset, ActivityTotals>();
        await foreach (var point in activity.Where(x => x.BucketOnUtc >= activitySince)
            .OrderBy(x => x.BucketOnUtc)
            .Select(x => new ControlPlaneActivityPoint(x.BucketOnUtc, x.Created, x.Completed, x.Failed, x.Cancelled))
            .AsAsyncEnumerable()
            .WithCancellation(cancellationToken))
        {
            var bucket = Truncate(point.BucketOnUtc, bucketSize);
            points.TryGetValue(bucket, out var totals);
            points[bucket] = totals.Add(point);
        }

        if (sinceUtc.HasValue && points.Count > 0)
        {
            var firstBucket = Truncate(activitySince, bucketSize);
            var lastBucket = Truncate(now, bucketSize);
            for (var bucket = firstBucket; bucket <= lastBucket; bucket = bucket.Add(bucketSize))
                points.TryAdd(bucket, default);
        }

        long Count(DurableActionStatus value) => status.FirstOrDefault(x => x.Key == value)?.Count ?? 0;
        return new ControlPlaneDashboardSnapshot
        {
            Pending = Count(DurableActionStatus.Pending),
            Locked = Count(DurableActionStatus.Locked),
            Completed = Count(DurableActionStatus.Completed),
            Failed = failures.Sum(x => x.Count),
            Cancelled = Count(DurableActionStatus.Cancelled),
            ConnectedInstances = connected,
            BacklogByLane = lanes.ToDictionary(x => x.Key ?? MuleSettings.DefaultLane, x => x.Count),
            FailuresByActionKey = failures.ToDictionary(x => x.Key, x => x.Count),
            Activity = points.Select(x => new ControlPlaneActivityPoint(
                x.Key, x.Value.Created, x.Value.Completed, x.Value.Failed, x.Value.Cancelled)).ToArray()
        };
    }

    public ValueTask<IReadOnlyCollection<ControlPlaneAgentSummary>> GetAgentsAsync(
        ServiceId? serviceId = null,
        EnvironmentId? environment = null,
        CancellationToken cancellationToken = default)
        => GetAgentsCoreAsync(serviceId, environment, null, cancellationToken);

    public ValueTask<IReadOnlyCollection<ControlPlaneAgentSummary>> GetAgentsAsync(
        ServiceId? serviceId,
        EnvironmentId? environment,
        DateTimeOffset sinceUtc,
        CancellationToken cancellationToken = default)
        => GetAgentsCoreAsync(serviceId, environment, sinceUtc, cancellationToken);

    private async ValueTask<IReadOnlyCollection<ControlPlaneAgentSummary>> GetAgentsCoreAsync(
        ServiceId? serviceId,
        EnvironmentId? environment,
        DateTimeOffset? sinceUtc,
        CancellationToken cancellationToken)
    {
        var query = _db.Agents.AsNoTracking().AsQueryable();
        if (serviceId is { } service) query = query.Where(x => x.ServiceId == service.Value);
        if (environment is { } environmentId) query = query.Where(x => x.Environment == environmentId.Value);
        if (sinceUtc is { } since) query = query.Where(x => x.LastSeenOnUtc >= since);
        var agents = await query.OrderByDescending(x => x.LastSeenOnUtc).ToListAsync(cancellationToken);
        return agents.Select(x => new ControlPlaneAgentSummary(
            ServiceId.From(x.ServiceId), EnvironmentId.From(x.Environment), InstanceId.From(x.InstanceId),
            x.ApplicationVersion, x.LastSeenOnUtc, x.LastAcknowledgedSequence,
            x.PendingJournalEntries, x.OldestJournalEntryOnUtc)).ToArray();
    }

    public ValueTask<IReadOnlyCollection<ControlPlaneCommandSummary>> GetCommandsAsync(
        int take = 100,
        CancellationToken cancellationToken = default)
        => GetCommandsCoreAsync(take, null, cancellationToken);

    public ValueTask<IReadOnlyCollection<ControlPlaneCommandSummary>> GetCommandsAsync(
        int take,
        DateTimeOffset sinceUtc,
        CancellationToken cancellationToken = default)
        => GetCommandsCoreAsync(take, sinceUtc, cancellationToken);

    private async ValueTask<IReadOnlyCollection<ControlPlaneCommandSummary>> GetCommandsCoreAsync(
        int take,
        DateTimeOffset? sinceUtc,
        CancellationToken cancellationToken)
    {
        var query = _db.Commands.AsNoTracking().AsQueryable();
        if (sinceUtc is { } since) query = query.Where(x => x.CreatedOnUtc >= since);
        var commands = await query.OrderByDescending(x => x.CreatedOnUtc)
            .Take(Math.Clamp(take, 1, 500)).ToListAsync(cancellationToken);
        var relatedIds = commands.Select(x => ReadUlid(x.Payload, "actionId")).Where(x => x.HasValue)
            .Select(x => x.Value).Distinct().ToArray();
        var relatedActions = relatedIds.Length == 0
            ? []
            : await _db.Actions.AsNoTracking().Where(x => relatedIds.Contains(x.ActionId)).ToListAsync(cancellationToken);
        var actionsByIdentity = relatedActions.ToDictionary(x => (x.ServiceId, x.Environment, x.ActionId));
        var traceIds = await GetTraceIdsAsync(relatedActions, cancellationToken);

        return commands.Select(x =>
        {
            var relatedActionId = ReadUlid(x.Payload, "actionId");
            var relatedAction = relatedActionId.HasValue
                ? actionsByIdentity.GetValueOrDefault((x.ServiceId, x.Environment, relatedActionId.Value))
                : null;
            return new ControlPlaneCommandSummary(
                x.CommandId, x.Kind, ServiceId.From(x.ServiceId), EnvironmentId.From(x.Environment),
                string.IsNullOrWhiteSpace(x.TargetInstanceId) ? null : InstanceId.From(x.TargetInstanceId),
                x.Status, x.CreatedOnUtc, x.ResultOnUtc, x.RequestedBy, x.ErrorCode, x.ResultMessage,
                relatedActionId, relatedActionId.HasValue ? traceIds.GetValueOrDefault(relatedActionId.Value) : null,
                relatedAction?.CorrelationId);
        }).ToArray();
    }

    private static DateTimeOffset Truncate(DateTimeOffset value, TimeSpan interval)
    {
        var ticks = value.UtcDateTime.Ticks;
        return new DateTimeOffset(ticks - ticks % interval.Ticks, TimeSpan.Zero);
    }

    private readonly record struct ActivityTotals(long Created, long Completed, long Failed, long Cancelled)
    {
        public ActivityTotals Add(ControlPlaneActivityPoint point) => new(
            Created + point.Created,
            Completed + point.Completed,
            Failed + point.Failed,
            Cancelled + point.Cancelled);
    }

    private async ValueTask UpsertAgentAsync(ControlPlaneHeartbeat heartbeat, CancellationToken cancellationToken)
    {
        var identity = heartbeat.Agent;
        var agent = await _db.Agents.SingleOrDefaultAsync(x => x.ServiceId == identity.ServiceId.Value
            && x.Environment == identity.Environment.Value && x.InstanceId == identity.InstanceId.Value, cancellationToken);
        if (agent == null)
        {
            agent = new ControlPlaneAgentRecord
            {
                ServiceId = identity.ServiceId.Value,
                Environment = identity.Environment.Value,
                InstanceId = identity.InstanceId.Value
            };
            await _db.Agents.AddAsync(agent, cancellationToken);
        }
        agent.ApplicationVersion = identity.ApplicationVersion;
        agent.Capabilities = JsonSerializer.Serialize(identity.Capabilities);
        agent.LastSeenOnUtc = heartbeat.SentOnUtc;
        agent.LastAcknowledgedSequence = Math.Max(agent.LastAcknowledgedSequence, heartbeat.LastAcknowledgedSequence);
        agent.PendingJournalEntries = heartbeat.PendingJournalEntries;
        agent.OldestJournalEntryOnUtc = heartbeat.OldestJournalEntryOnUtc;
    }

    private void ApplyProjection(
        ControlPlaneEventEnvelope envelope,
        IDictionary<Ulid, ControlPlaneActionProjection> projections,
        string service,
        string environment)
    {
        if (!projections.TryGetValue(envelope.ActionId, out var projection))
        {
            projection = new ControlPlaneActionProjection
            {
                ServiceId = service,
                Environment = environment,
                ActionId = envelope.ActionId,
                CreatedOnUtc = envelope.OccurredOnUtc,
                Status = DurableActionStatus.Pending
            };
            projections[envelope.ActionId] = projection;
            _db.Actions.Add(projection);
        }

        projection.InstanceId = envelope.Agent.InstanceId.Value;
        projection.ActionKey = envelope.ActionKey.Value ?? projection.ActionKey ?? "unknown";
        projection.Lane = envelope.Lane ?? projection.Lane ?? MuleSettings.DefaultLane;
        projection.CorrelationId = envelope.CorrelationId ?? projection.CorrelationId;
        projection.Tenant = ReadMetadataValue(envelope.Metadata, MuleMetadata.Tenant) ?? projection.Tenant;
        projection.Resource = ReadMetadataValue(envelope.Metadata, MuleMetadata.Resource) ?? projection.Resource;
        ApplyReplayMetadata(projection, envelope.Metadata);
        projection.UpdatedOnUtc = envelope.OccurredOnUtc;
        switch (envelope.Kind)
        {
            case ControlPlaneEventKind.ActionCreated:
                projection.Status = DurableActionStatus.Pending;
                break;
            case ControlPlaneEventKind.ExecutionStarted:
                projection.Status = DurableActionStatus.Locked;
                projection.NextAttemptOnUtc = null;
                break;
            case ControlPlaneEventKind.AttemptStarted:
                projection.Status = DurableActionStatus.Locked;
                projection.Attempts++;
                projection.NextAttemptOnUtc = null;
                break;
            case ControlPlaneEventKind.AttemptFailed:
                projection.Status = DurableActionStatus.Pending;
                projection.LastError = ReadError(envelope.Payload);
                projection.NextAttemptOnUtc = ReadDateTimeOffset(envelope.Payload, "nextAttemptOnUtc");
                break;
            case ControlPlaneEventKind.RetryScheduled:
                projection.Status = DurableActionStatus.Pending;
                projection.NextAttemptOnUtc = ReadDateTimeOffset(envelope.Payload, "nextAttemptOnUtc");
                break;
            case ControlPlaneEventKind.ActionCompleted:
            case ControlPlaneEventKind.ReplayCompleted:
                projection.Status = DurableActionStatus.Completed;
                projection.TerminalOnUtc = envelope.OccurredOnUtc;
                projection.LastError = null;
                projection.NextAttemptOnUtc = null;
                break;
            case ControlPlaneEventKind.RetriesExhausted:
            case ControlPlaneEventKind.ReplayFailed:
                projection.Status = DurableActionStatus.Failed;
                projection.TerminalOnUtc = envelope.OccurredOnUtc;
                projection.LastError = ReadError(envelope.Payload);
                projection.NextAttemptOnUtc = null;
                break;
            case ControlPlaneEventKind.ActionCancelled:
                projection.Status = DurableActionStatus.Cancelled;
                projection.TerminalOnUtc = envelope.OccurredOnUtc;
                projection.NextAttemptOnUtc = null;
                break;
            case ControlPlaneEventKind.ReplayAccepted:
                var replayActionId = ReadUlid(envelope.Payload, "replayActionId");
                var replayRootActionId = ReadUlid(envelope.Payload, "replayRootActionId") ?? envelope.ActionId;
                var replaySequence = ReadInt32(envelope.Payload, "replaySequence");
                projection.ReplayActionId = replayActionId ?? projection.ReplayActionId;
                projection.ReplayRootActionId ??= replayRootActionId;
                if (replayActionId is { } relatedId && projections.TryGetValue(relatedId, out var replayProjection))
                {
                    replayProjection.ReplayOfActionId = envelope.ActionId;
                    replayProjection.ReplayRootActionId = replayRootActionId;
                    replayProjection.ReplaySequence = replaySequence;
                }
                break;
        }
    }

    private async ValueTask ApplyActivityAsync(
        ControlPlaneEventEnvelope envelope,
        IDictionary<DateTimeOffset, ControlPlaneActivityBucket> cache,
        string service,
        string environment,
        CancellationToken cancellationToken)
    {
        if (envelope.Kind is not (ControlPlaneEventKind.ActionCreated
            or ControlPlaneEventKind.ActionCompleted
            or ControlPlaneEventKind.ReplayCompleted
            or ControlPlaneEventKind.RetriesExhausted
            or ControlPlaneEventKind.ReplayFailed
            or ControlPlaneEventKind.ActionCancelled))
            return;

        var value = envelope.OccurredOnUtc.UtcDateTime;
        var bucketOnUtc = new DateTimeOffset(value.Year, value.Month, value.Day, value.Hour, value.Minute, 0, TimeSpan.Zero);
        if (!cache.TryGetValue(bucketOnUtc, out var bucket))
        {
            bucket = await _db.Activity.SingleOrDefaultAsync(x => x.ServiceId == service
                && x.Environment == environment && x.BucketOnUtc == bucketOnUtc, cancellationToken);
            if (bucket == null)
            {
                bucket = new ControlPlaneActivityBucket { ServiceId = service, Environment = environment, BucketOnUtc = bucketOnUtc };
                _db.Activity.Add(bucket);
            }
            cache[bucketOnUtc] = bucket;
        }

        switch (envelope.Kind)
        {
            case ControlPlaneEventKind.ActionCreated: bucket.Created++; break;
            case ControlPlaneEventKind.ActionCompleted:
            case ControlPlaneEventKind.ReplayCompleted: bucket.Completed++; break;
            case ControlPlaneEventKind.RetriesExhausted:
            case ControlPlaneEventKind.ReplayFailed: bucket.Failed++; break;
            case ControlPlaneEventKind.ActionCancelled: bucket.Cancelled++; break;
        }
    }

    private static ControlPlaneStoredEvent ToRecord(ControlPlaneEventEnvelope value) => new()
    {
        EventId = value.EventId,
        ContractVersion = value.ContractVersion,
        ServiceId = value.Agent.ServiceId.Value,
        InstanceId = value.Agent.InstanceId.Value,
        Environment = value.Agent.Environment.Value,
        ApplicationVersion = value.Agent.ApplicationVersion,
        Sequence = value.Sequence,
        Kind = value.Kind,
        PayloadType = value.PayloadType.Value,
        PayloadVersion = value.PayloadVersion,
        Payload = value.Payload.ToArray(),
        OccurredOnUtc = value.OccurredOnUtc,
        ActionId = value.ActionId,
        ActionKey = value.ActionKey.Value,
        Lane = value.Lane,
        CorrelationId = value.CorrelationId,
        Metadata = JsonSerializer.Serialize(value.Metadata)
    };

    private static ControlPlaneEventEnvelope ToEnvelope(ControlPlaneStoredEvent value) => new()
    {
        EventId = value.EventId,
        ContractVersion = value.ContractVersion,
        Agent = new ControlPlaneAgentIdentity
        {
            ServiceId = ServiceId.From(value.ServiceId),
            InstanceId = InstanceId.From(value.InstanceId),
            Environment = EnvironmentId.From(value.Environment),
            ApplicationVersion = value.ApplicationVersion
        },
        Sequence = value.Sequence,
        Kind = value.Kind,
        PayloadType = ContractType.From(value.PayloadType),
        PayloadVersion = value.PayloadVersion,
        Payload = value.Payload ?? Array.Empty<byte>(),
        OccurredOnUtc = value.OccurredOnUtc,
        ActionId = value.ActionId,
        ActionKey = string.IsNullOrWhiteSpace(value.ActionKey) ? default : ActionKey.From(value.ActionKey),
        Lane = value.Lane,
        CorrelationId = value.CorrelationId,
        Metadata = string.IsNullOrWhiteSpace(value.Metadata)
            ? new Dictionary<string, string>()
            : JsonSerializer.Deserialize<Dictionary<string, string>>(value.Metadata)
    };

    private static ControlPlaneCommandEnvelope ToEnvelope(ControlPlaneCommandRecord value) => new()
    {
        CommandId = value.CommandId,
        ContractVersion = value.ContractVersion,
        Kind = value.Kind,
        ServiceId = ServiceId.From(value.ServiceId),
        Environment = EnvironmentId.From(value.Environment),
        TargetInstanceId = string.IsNullOrWhiteSpace(value.TargetInstanceId) ? null : InstanceId.From(value.TargetInstanceId),
        PayloadType = ContractType.From(value.PayloadType),
        PayloadVersion = value.PayloadVersion,
        Payload = value.Payload ?? Array.Empty<byte>(),
        CreatedOnUtc = value.CreatedOnUtc,
        ExpiresOnUtc = value.ExpiresOnUtc,
        RequestedBy = value.RequestedBy,
        Reason = value.Reason,
        DispatchToken = value.DispatchToken
    };

    private async Task<IReadOnlyDictionary<Ulid, string>> GetTraceIdsAsync(
        IReadOnlyCollection<ControlPlaneActionProjection> actions,
        CancellationToken cancellationToken)
    {
        if (actions.Count == 0)
            return new Dictionary<Ulid, string>();

        var actionIds = actions.Select(item => item.ActionId).Distinct().ToArray();
        var candidates = await _db.Events.AsNoTracking()
            .Where(item => actionIds.Contains(item.ActionId) && item.Metadata != null)
            .OrderBy(item => item.OccurredOnUtc)
            .Select(item => new { item.ActionId, item.Metadata })
            .ToListAsync(cancellationToken);
        var traceIds = new Dictionary<Ulid, string>();
        foreach (var candidate in candidates)
        {
            if (traceIds.ContainsKey(candidate.ActionId))
                continue;

            var traceId = ReadTraceId(candidate.Metadata);
            if (!string.IsNullOrWhiteSpace(traceId))
                traceIds[candidate.ActionId] = traceId;
        }
        return traceIds;
    }

    private static ControlPlaneActionSummary ToSummary(ControlPlaneActionProjection value, string traceId = null) => new()
    {
        ActionId = value.ActionId,
        ServiceId = ServiceId.From(value.ServiceId),
        Environment = EnvironmentId.From(value.Environment),
        InstanceId = InstanceId.From(value.InstanceId),
        ActionKey = ActionKey.From(value.ActionKey),
        Lane = value.Lane,
        TraceId = traceId,
        CorrelationId = value.CorrelationId,
        Tenant = string.IsNullOrWhiteSpace(value.Tenant) ? null : TenantKey.From(value.Tenant),
        Resource = string.IsNullOrWhiteSpace(value.Resource) ? null : ResourceKey.From(value.Resource),
        ReplayOfActionId = value.ReplayOfActionId,
        ReplayRootActionId = value.ReplayRootActionId,
        ReplayActionId = value.ReplayActionId,
        ReplaySequence = value.ReplaySequence,
        Status = value.Status,
        OperationalStatus = value.ReplayActionId.HasValue
            ? ControlPlaneActionStatus.Replayed
            : (ControlPlaneActionStatus)(int)value.Status,
        Attempts = value.Attempts,
        LastError = value.LastError,
        CreatedOnUtc = value.CreatedOnUtc,
        UpdatedOnUtc = value.UpdatedOnUtc,
        NextAttemptOnUtc = value.NextAttemptOnUtc,
        TerminalOnUtc = value.TerminalOnUtc
    };

    private static string ReadTraceId(string metadata)
    {
        if (string.IsNullOrWhiteSpace(metadata))
            return null;

        try
        {
            var values = JsonSerializer.Deserialize<Dictionary<string, string>>(metadata);
            if (values == null)
                return null;
            var traceParent = values.FirstOrDefault(item =>
                string.Equals(item.Key, "traceparent", StringComparison.OrdinalIgnoreCase)).Value;
            var traceState = values.FirstOrDefault(item =>
                string.Equals(item.Key, "tracestate", StringComparison.OrdinalIgnoreCase)).Value;
            return ActivityContext.TryParse(traceParent, traceState, true, out var context)
                ? context.TraceId.ToHexString()
                : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static void ApplyReplayMetadata(
        ControlPlaneActionProjection projection,
        IReadOnlyDictionary<string, string> metadata)
    {
        if (metadata == null || metadata.Count == 0)
            return;

        projection.ReplayOfActionId ??= ReadMetadataUlid(metadata, MuleReplayMetadata.SourceActionId);
        projection.ReplayRootActionId ??= ReadMetadataUlid(metadata, MuleReplayMetadata.RootActionId);
        if (!projection.ReplaySequence.HasValue
            && int.TryParse(ReadMetadataValue(metadata, MuleReplayMetadata.Sequence), out var sequence))
            projection.ReplaySequence = sequence;
    }

    private static Ulid? ReadMetadataUlid(IReadOnlyDictionary<string, string> metadata, string key)
        => Ulid.TryParse(ReadMetadataValue(metadata, key), out var value) ? value : null;

    private static string ReadMetadataValue(IReadOnlyDictionary<string, string> metadata, string key)
        => metadata.FirstOrDefault(item => string.Equals(item.Key, key, StringComparison.OrdinalIgnoreCase)).Value;

    private static long GetContiguousSequence(IEnumerable<ControlPlaneEventEnvelope> events)
    {
        var ordered = events.Select(x => x.Sequence).Distinct().OrderBy(x => x).ToArray();
        if (ordered.Length == 0) return 0;
        var contiguous = ordered[0];
        foreach (var sequence in ordered.Skip(1))
        {
            if (sequence != contiguous + 1) break;
            contiguous = sequence;
        }
        return contiguous;
    }

    private static bool IsTerminal(ControlPlaneCommandStatus status)
        => status is ControlPlaneCommandStatus.Completed or ControlPlaneCommandStatus.Failed
            or ControlPlaneCommandStatus.Rejected or ControlPlaneCommandStatus.Expired;

    private async ValueTask TryExpireCommandAsync(Ulid commandId, DateTimeOffset now, CancellationToken cancellationToken)
    {
        var command = await _db.Commands.SingleOrDefaultAsync(x => x.CommandId == commandId, cancellationToken);
        if (command == null || IsTerminal(command.Status) || command.ExpiresOnUtc is not { } expiration || expiration > now)
            return;
        command.Status = ControlPlaneCommandStatus.Expired;
        command.ResultOnUtc = now;
        command.LeaseExpiresOnUtc = null;
        command.ConcurrencyToken = Ulid.NewUlid();
        try
        {
            await _db.SaveChangesAsync(cancellationToken);
            _db.Entry(command).State = EntityState.Detached;
        }
        catch (DbUpdateConcurrencyException)
        {
            _db.ChangeTracker.Clear();
        }
    }

    private static bool CanClaim(ControlPlaneCommandRecord command, string instance, DateTimeOffset now)
    {
        var available = command.Status == ControlPlaneCommandStatus.Pending
            || command.Status == ControlPlaneCommandStatus.Dispatched
            && command.LeaseExpiresOnUtc is { } leaseExpiration
            && leaseExpiration <= now;
        var active = command.ExpiresOnUtc is not { } expiration || expiration > now;
        var targetMatches = command.TargetInstanceId == null || command.TargetInstanceId == instance;
        return available && active && targetMatches;
    }

    private static TimeSpan Normalize(TimeSpan value, TimeSpan fallback) => value <= TimeSpan.Zero ? fallback : value;

    private static string ReadError(byte[] payload)
    {
        if (payload == null || payload.Length == 0) return null;
        try
        {
            using var document = JsonDocument.Parse(payload);
            return TryGetProperty(document.RootElement, "error", out var error) ? error.GetString() : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static DateTimeOffset? ReadDateTimeOffset(byte[] payload, string propertyName)
    {
        if (payload == null || payload.Length == 0) return null;
        try
        {
            using var document = JsonDocument.Parse(payload);
            return TryGetProperty(document.RootElement, propertyName, out var value)
                && value.TryGetDateTimeOffset(out var parsed)
                ? parsed
                : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static Ulid? ReadUlid(byte[] payload, string propertyName)
    {
        var value = ReadString(payload, propertyName);
        return Ulid.TryParse(value, out var parsed) ? parsed : null;
    }

    private static int? ReadInt32(byte[] payload, string propertyName)
    {
        if (payload == null || payload.Length == 0) return null;
        try
        {
            using var document = JsonDocument.Parse(payload);
            return TryGetProperty(document.RootElement, propertyName, out var value) && value.TryGetInt32(out var parsed)
                ? parsed
                : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static string ReadString(byte[] payload, string propertyName)
    {
        if (payload == null || payload.Length == 0) return null;
        try
        {
            using var document = JsonDocument.Parse(payload);
            return TryGetProperty(document.RootElement, propertyName, out var value) && value.ValueKind == JsonValueKind.String
                ? value.GetString()
                : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static bool TryGetProperty(JsonElement element, string propertyName, out JsonElement value)
    {
        if (element.ValueKind == JsonValueKind.Object)
        {
            foreach (var property in element.EnumerateObject())
            {
                if (string.Equals(property.Name, propertyName, StringComparison.OrdinalIgnoreCase))
                {
                    value = property.Value;
                    return true;
                }
            }
        }

        value = default;
        return false;
    }
}
