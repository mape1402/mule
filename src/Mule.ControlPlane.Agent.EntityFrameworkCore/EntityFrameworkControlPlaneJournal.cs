namespace Mule.ControlPlane.Agent.EntityFrameworkCore;

using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Agent;
using Mule.EntityFrameworkCore;

internal sealed class EntityFrameworkControlPlaneJournal<TDbContext> : IControlPlaneJournal
    where TDbContext : DbContext
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ControlPlaneAgentIdentity _identity;
    private readonly SemaphoreSlim _acknowledgementGate = new(1, 1);
    private long _lastAcknowledgedSequence;

    public EntityFrameworkControlPlaneJournal(
        IServiceScopeFactory scopeFactory,
        IOptions<MuleControlPlaneAgentOptions> options)
    {
        _scopeFactory = scopeFactory ?? throw new ArgumentNullException(nameof(scopeFactory));
        _identity = options?.Value.Identity ?? throw new InvalidOperationException("A Control Plane agent identity is required.");
    }

    public async ValueTask<ControlPlaneEventEnvelope> AppendAsync(
        ControlPlaneEventEnvelope envelope,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        using var scope = _scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<TDbContext>();
        var entry = EntityFrameworkControlPlaneJournalMapper.ToEntry(envelope);
        await db.Set<MuleLifecycleJournalEntry>().AddAsync(entry, cancellationToken);
        await db.SaveChangesAsync(cancellationToken);
        return envelope with { Sequence = entry.Sequence };
    }

    public async ValueTask<IReadOnlyCollection<ControlPlaneEventEnvelope>> ReadPendingAsync(
        int batchSize,
        CancellationToken cancellationToken = default)
    {
        using var scope = _scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<TDbContext>();
        var entries = await db.Set<MuleLifecycleJournalEntry>()
            .AsNoTracking()
            .Where(x => x.ServiceId == _identity.ServiceId.Value && x.Environment == _identity.Environment.Value)
            .OrderBy(x => x.Sequence)
            .Take(Math.Max(1, batchSize))
            .ToListAsync(cancellationToken);
        return entries.Select(item => EntityFrameworkControlPlaneJournalMapper.ToEnvelope(item, _identity)).ToArray();
    }

    public async ValueTask AcknowledgeAsync(
        ControlPlaneEventAck acknowledgement,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(acknowledgement);
        var ids = acknowledgement.AcceptedEventIds.Concat(acknowledgement.RejectedEventIds).Distinct().ToArray();
        if (ids.Length == 0)
            return;

        using var scope = _scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<TDbContext>();
        var entries = await db.Set<MuleLifecycleJournalEntry>().Where(x => ids.Contains(x.EventId)).ToListAsync(cancellationToken);
        if (entries.Count == 0)
            return;
        db.RemoveRange(entries);
        await db.SaveChangesAsync(cancellationToken);
        var sequence = entries.Max(x => x.Sequence);
        await _acknowledgementGate.WaitAsync(cancellationToken);
        try
        {
            _lastAcknowledgedSequence = Math.Max(_lastAcknowledgedSequence, sequence);
        }
        finally
        {
            _acknowledgementGate.Release();
        }
    }

    public async ValueTask<ControlPlaneJournalState> GetStateAsync(CancellationToken cancellationToken = default)
    {
        using var scope = _scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<TDbContext>();
        var query = db.Set<MuleLifecycleJournalEntry>().AsNoTracking()
            .Where(x => x.ServiceId == _identity.ServiceId.Value && x.Environment == _identity.Environment.Value);
        long acknowledgedSequence;
        await _acknowledgementGate.WaitAsync(cancellationToken);
        try
        {
            acknowledgedSequence = _lastAcknowledgedSequence;
        }
        finally
        {
            _acknowledgementGate.Release();
        }
        return new ControlPlaneJournalState(
            acknowledgedSequence,
            await query.CountAsync(cancellationToken),
            await query.OrderBy(x => x.Sequence).Select(x => (DateTimeOffset?)x.OccurredOnUtc).FirstOrDefaultAsync(cancellationToken));
    }
}

internal static class EntityFrameworkControlPlaneJournalMapper
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    public static MuleLifecycleJournalEntry ToEntry(ControlPlaneEventEnvelope value) => new()
    {
        EventId = value.EventId,
        Sequence = value.Sequence > 0 ? value.Sequence : ControlPlaneSequence.Next(),
        ServiceId = value.Agent.ServiceId.Value,
        Environment = value.Agent.Environment.Value,
        InstanceId = value.Agent.InstanceId.Value,
        ApplicationVersion = value.Agent.ApplicationVersion,
        Kind = (Mule.Lifecycle.MuleLifecycleEventKind)(int)value.Kind,
        PayloadType = value.PayloadType.Value,
        ActionId = value.ActionId,
        ActionKey = value.ActionKey.Value,
        Lane = value.Lane,
        CorrelationId = value.CorrelationId,
        OccurredOnUtc = value.OccurredOnUtc,
        Payload = value.Payload ?? Array.Empty<byte>(),
        Metadata = JsonSerializer.Serialize(value.Metadata, Json)
    };

    public static ControlPlaneEventEnvelope ToEnvelope(
        MuleLifecycleJournalEntry value,
        ControlPlaneAgentIdentity dispatchingAgent = null) => new()
        {
            EventId = value.EventId,
            Sequence = value.Sequence,
            Agent = dispatchingAgent ?? new ControlPlaneAgentIdentity
            {
                ServiceId = ServiceId.From(value.ServiceId),
                Environment = EnvironmentId.From(value.Environment),
                InstanceId = InstanceId.From(value.InstanceId),
                ApplicationVersion = value.ApplicationVersion
            },
            Kind = (ControlPlaneEventKind)(int)value.Kind,
            PayloadType = ContractType.From(string.IsNullOrWhiteSpace(value.PayloadType)
                ? $"mule.{value.Kind.ToString().ToLowerInvariant()}.v1"
                : value.PayloadType),
            Payload = value.Payload ?? Array.Empty<byte>(),
            OccurredOnUtc = value.OccurredOnUtc,
            ActionId = value.ActionId,
            ActionKey = string.IsNullOrWhiteSpace(value.ActionKey) ? default : ActionKey.From(value.ActionKey),
            Lane = value.Lane,
            CorrelationId = value.CorrelationId,
            Metadata = string.IsNullOrWhiteSpace(value.Metadata)
            ? new Dictionary<string, string>()
            : JsonSerializer.Deserialize<Dictionary<string, string>>(value.Metadata, Json)
        };
}

internal static class ControlPlaneSequence
{
    private static long _value = DateTimeOffset.UtcNow.UtcTicks;
    public static long Next() => Interlocked.Increment(ref _value);
}
