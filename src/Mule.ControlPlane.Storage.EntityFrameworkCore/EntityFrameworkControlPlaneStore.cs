namespace Mule.ControlPlane.Storage.EntityFrameworkCore;

using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Mule.ControlPlane.Server;

internal sealed class EntityFrameworkControlPlaneStore : IControlPlaneServerStore, IControlPlaneQueryService
{
    private readonly ControlPlaneDbContext _db;

    public EntityFrameworkControlPlaneStore(ControlPlaneDbContext db)
        => _db = db ?? throw new ArgumentNullException(nameof(db));

    public async ValueTask<ControlPlaneEventAck> IngestAsync(
        ControlPlaneAgentIdentity agent,
        IReadOnlyCollection<ControlPlaneEventEnvelope> events,
        CancellationToken cancellationToken = default)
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
            SentOnUtc = additions.LastOrDefault()?.OccurredOnUtc ?? DateTimeOffset.UtcNow,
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
        await UpsertAgentAsync(heartbeat, cancellationToken);
        await _db.SaveChangesAsync(cancellationToken);
    }

    public async ValueTask<ControlPlaneCommandEnvelope> AddCommandAsync(
        ControlPlaneCommandEnvelope command,
        CancellationToken cancellationToken = default)
    {
        var existing = await _db.Commands.AsNoTracking().SingleOrDefaultAsync(x => x.CommandId == command.CommandId, cancellationToken);
        if (existing != null)
            return ToEnvelope(existing);

        await _db.Commands.AddAsync(new ControlPlaneCommandRecord
        {
            CommandId = command.CommandId,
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
        }, cancellationToken);
        await _db.SaveChangesAsync(cancellationToken);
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
        var expired = await _db.Commands
            .Where(x => x.ServiceId == service && x.Environment == environment
                && x.Status == ControlPlaneCommandStatus.Pending
                && x.ExpiresOnUtc != null && x.ExpiresOnUtc <= now)
            .ToListAsync(cancellationToken);
        foreach (var command in expired)
            command.Status = ControlPlaneCommandStatus.Expired;

        var commands = await _db.Commands
            .Where(x => x.ServiceId == service && x.Environment == environment
                && x.Status == ControlPlaneCommandStatus.Pending
                && (x.ExpiresOnUtc == null || x.ExpiresOnUtc > now)
                && (x.TargetInstanceId == null || x.TargetInstanceId == instance))
            .OrderBy(x => x.CreatedOnUtc)
            .Take(Math.Max(1, batchSize))
            .ToListAsync(cancellationToken);
        foreach (var command in commands)
        {
            command.Status = ControlPlaneCommandStatus.Dispatched;
            command.DispatchedInstanceId = instance;
            command.DispatchedOnUtc = now;
        }

        if (expired.Count > 0 || commands.Count > 0)
            await _db.SaveChangesAsync(cancellationToken);
        return commands.Select(ToEnvelope).ToArray();
    }

    public async ValueTask RecordCommandResultAsync(ControlPlaneCommandResult result, CancellationToken cancellationToken = default)
    {
        var command = await _db.Commands.SingleOrDefaultAsync(x => x.CommandId == result.CommandId, cancellationToken);
        if (command == null)
            return;
        if (IsTerminal(command.Status))
            return;

        command.Status = result.Status;
        command.ResultOnUtc = result.OccurredOnUtc;
        command.ErrorCode = result.ErrorCode;
        command.ResultMessage = result.Message;
        command.ResultPayload = result.Payload.ToArray();
        command.DispatchedInstanceId ??= result.Agent.InstanceId.Value;
        await _db.SaveChangesAsync(cancellationToken);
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
            Payload = command.ResultPayload ?? Array.Empty<byte>()
        };
    }

    public async ValueTask<ControlPlaneActionPage> GetActionsAsync(ControlPlaneActionQuery query, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        var source = _db.Actions.AsNoTracking().AsQueryable();
        if (query.ServiceId is { } service) source = source.Where(x => x.ServiceId == service.Value);
        if (query.Environment is { } environment) source = source.Where(x => x.Environment == environment.Value);
        if (query.Status is { } status) source = source.Where(x => x.Status == status);
        if (!string.IsNullOrWhiteSpace(query.Lane)) source = source.Where(x => x.Lane == query.Lane);
        if (!string.IsNullOrWhiteSpace(query.ActionKey)) source = source.Where(x => x.ActionKey == query.ActionKey);
        if (!string.IsNullOrWhiteSpace(query.Search))
        {
            var search = query.Search.Trim();
            source = source.Where(x => x.ActionKey.Contains(search)
                || (x.CorrelationId != null && x.CorrelationId.Contains(search))
                || x.ActionId.ToString() == search);
        }

        var count = await source.LongCountAsync(cancellationToken);
        source = query.Descending ? source.OrderByDescending(x => x.UpdatedOnUtc) : source.OrderBy(x => x.UpdatedOnUtc);
        var page = Math.Max(1, query.Page);
        var size = Math.Clamp(query.PageSize, 1, 200);
        var items = await source.Skip((page - 1) * size).Take(size).ToListAsync(cancellationToken);
        return new ControlPlaneActionPage(items.Select(ToSummary).ToArray(), count, page, size);
    }

    public async ValueTask<ControlPlaneActionSummary> GetActionAsync(Ulid actionId, CancellationToken cancellationToken = default)
    {
        var item = await _db.Actions.AsNoTracking().OrderByDescending(x => x.UpdatedOnUtc)
            .FirstOrDefaultAsync(x => x.ActionId == actionId, cancellationToken);
        return item == null ? null : ToSummary(item);
    }

    public async ValueTask<IReadOnlyCollection<ControlPlaneEventEnvelope>> GetActionEventsAsync(
        Ulid actionId,
        CancellationToken cancellationToken = default)
    {
        var events = await _db.Events.AsNoTracking().Where(x => x.ActionId == actionId)
            .OrderBy(x => x.OccurredOnUtc).ThenBy(x => x.Sequence).ToListAsync(cancellationToken);
        return events.Select(ToEnvelope).ToArray();
    }

    public async ValueTask<ControlPlaneDashboardSnapshot> GetDashboardAsync(
        ServiceId? serviceId = null,
        EnvironmentId? environment = null,
        CancellationToken cancellationToken = default)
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

        var status = await actions.GroupBy(x => x.Status).Select(x => new { x.Key, Count = x.LongCount() }).ToListAsync(cancellationToken);
        var lanes = await actions.Where(x => x.Status == DurableActionStatus.Pending || x.Status == DurableActionStatus.Locked)
            .GroupBy(x => x.Lane).Select(x => new { x.Key, Count = x.LongCount() }).ToListAsync(cancellationToken);
        var failures = await actions.Where(x => x.Status == DurableActionStatus.Failed)
            .GroupBy(x => x.ActionKey).Select(x => new { x.Key, Count = x.LongCount() }).ToListAsync(cancellationToken);
        var connectedSince = DateTimeOffset.UtcNow.AddMinutes(-2);
        var connected = await agents.LongCountAsync(x => x.LastSeenOnUtc >= connectedSince, cancellationToken);
        var since = DateTimeOffset.UtcNow.AddHours(-24);
        var points = await activity.Where(x => x.BucketOnUtc >= since).OrderBy(x => x.BucketOnUtc).ToListAsync(cancellationToken);

        long Count(DurableActionStatus value) => status.FirstOrDefault(x => x.Key == value)?.Count ?? 0;
        return new ControlPlaneDashboardSnapshot
        {
            Pending = Count(DurableActionStatus.Pending),
            Locked = Count(DurableActionStatus.Locked),
            Completed = Count(DurableActionStatus.Completed),
            Failed = Count(DurableActionStatus.Failed),
            Cancelled = Count(DurableActionStatus.Cancelled),
            ConnectedInstances = connected,
            BacklogByLane = lanes.ToDictionary(x => x.Key ?? MuleSettings.DefaultLane, x => x.Count),
            FailuresByActionKey = failures.ToDictionary(x => x.Key, x => x.Count),
            Activity = points.Select(x => new ControlPlaneActivityPoint(x.BucketOnUtc, x.Created, x.Completed, x.Failed, x.Cancelled)).ToArray()
        };
    }

    public async ValueTask<IReadOnlyCollection<ControlPlaneAgentSummary>> GetAgentsAsync(
        ServiceId? serviceId = null,
        EnvironmentId? environment = null,
        CancellationToken cancellationToken = default)
    {
        var query = _db.Agents.AsNoTracking().AsQueryable();
        if (serviceId is { } service) query = query.Where(x => x.ServiceId == service.Value);
        if (environment is { } environmentId) query = query.Where(x => x.Environment == environmentId.Value);
        var agents = await query.OrderByDescending(x => x.LastSeenOnUtc).ToListAsync(cancellationToken);
        return agents.Select(x => new ControlPlaneAgentSummary(
            ServiceId.From(x.ServiceId), EnvironmentId.From(x.Environment), InstanceId.From(x.InstanceId),
            x.ApplicationVersion, x.LastSeenOnUtc, x.LastAcknowledgedSequence,
            x.PendingJournalEntries, x.OldestJournalEntryOnUtc)).ToArray();
    }

    public async ValueTask<IReadOnlyCollection<ControlPlaneCommandSummary>> GetCommandsAsync(
        int take = 100,
        CancellationToken cancellationToken = default)
    {
        var commands = await _db.Commands.AsNoTracking().OrderByDescending(x => x.CreatedOnUtc)
            .Take(Math.Clamp(take, 1, 500)).ToListAsync(cancellationToken);
        return commands.Select(x => new ControlPlaneCommandSummary(
            x.CommandId, x.Kind, ServiceId.From(x.ServiceId), EnvironmentId.From(x.Environment),
            string.IsNullOrWhiteSpace(x.TargetInstanceId) ? null : InstanceId.From(x.TargetInstanceId),
            x.Status, x.CreatedOnUtc, x.ResultOnUtc, x.RequestedBy, x.ErrorCode, x.ResultMessage)).ToArray();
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
        projection.UpdatedOnUtc = envelope.OccurredOnUtc;
        switch (envelope.Kind)
        {
            case ControlPlaneEventKind.ActionCreated:
                projection.Status = DurableActionStatus.Pending;
                break;
            case ControlPlaneEventKind.ExecutionStarted:
                projection.Status = DurableActionStatus.Locked;
                break;
            case ControlPlaneEventKind.AttemptStarted:
                projection.Status = DurableActionStatus.Locked;
                projection.Attempts++;
                break;
            case ControlPlaneEventKind.AttemptFailed:
            case ControlPlaneEventKind.RetryScheduled:
                projection.Status = DurableActionStatus.Pending;
                projection.LastError = ReadError(envelope.Payload);
                break;
            case ControlPlaneEventKind.ActionCompleted:
            case ControlPlaneEventKind.ReplayCompleted:
                projection.Status = DurableActionStatus.Completed;
                projection.TerminalOnUtc = envelope.OccurredOnUtc;
                projection.LastError = null;
                break;
            case ControlPlaneEventKind.RetriesExhausted:
            case ControlPlaneEventKind.ReplayFailed:
                projection.Status = DurableActionStatus.Failed;
                projection.TerminalOnUtc = envelope.OccurredOnUtc;
                projection.LastError = ReadError(envelope.Payload);
                break;
            case ControlPlaneEventKind.ActionCancelled:
                projection.Status = DurableActionStatus.Cancelled;
                projection.TerminalOnUtc = envelope.OccurredOnUtc;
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
        Reason = value.Reason
    };

    private static ControlPlaneActionSummary ToSummary(ControlPlaneActionProjection value) => new()
    {
        ActionId = value.ActionId,
        ServiceId = ServiceId.From(value.ServiceId),
        Environment = EnvironmentId.From(value.Environment),
        ActionKey = ActionKey.From(value.ActionKey),
        Lane = value.Lane,
        CorrelationId = value.CorrelationId,
        Status = value.Status,
        Attempts = value.Attempts,
        LastError = value.LastError,
        CreatedOnUtc = value.CreatedOnUtc,
        UpdatedOnUtc = value.UpdatedOnUtc,
        NextAttemptOnUtc = value.NextAttemptOnUtc,
        TerminalOnUtc = value.TerminalOnUtc
    };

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

    private static string ReadError(byte[] payload)
    {
        if (payload == null || payload.Length == 0) return null;
        try
        {
            using var document = JsonDocument.Parse(payload);
            return document.RootElement.TryGetProperty("error", out var error) ? error.GetString() : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }
}
