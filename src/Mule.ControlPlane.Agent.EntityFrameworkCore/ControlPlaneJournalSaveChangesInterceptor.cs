namespace Mule.ControlPlane.Agent.EntityFrameworkCore;

using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.ChangeTracking;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Agent;
using Mule.EntityFrameworkCore;
using Mule.Lifecycle;

internal sealed class ControlPlaneJournalSaveChangesInterceptor : SaveChangesInterceptor, IMuleEntityFrameworkInterceptor
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private readonly ControlPlaneAgentIdentity _identity;
    private readonly ControlPlaneJournalSignal _signal;

    public ControlPlaneJournalSaveChangesInterceptor(
        IOptions<MuleControlPlaneAgentOptions> options,
        ControlPlaneJournalSignal signal)
    {
        _identity = options?.Value.Identity ?? throw new InvalidOperationException("A Control Plane agent identity is required.");
        _signal = signal ?? throw new ArgumentNullException(nameof(signal));
    }

    public override InterceptionResult<int> SavingChanges(
        DbContextEventData eventData,
        InterceptionResult<int> result)
    {
        Capture(eventData.Context);
        return result;
    }

    public override ValueTask<InterceptionResult<int>> SavingChangesAsync(
        DbContextEventData eventData,
        InterceptionResult<int> result,
        CancellationToken cancellationToken = default)
    {
        Capture(eventData.Context);
        return ValueTask.FromResult(result);
    }

    public override int SavedChanges(SaveChangesCompletedEventData eventData, int result)
    {
        _signal.Pulse();
        return result;
    }

    public override ValueTask<int> SavedChangesAsync(
        SaveChangesCompletedEventData eventData,
        int result,
        CancellationToken cancellationToken = default)
    {
        _signal.Pulse();
        return ValueTask.FromResult(result);
    }

    public override void SaveChangesFailed(DbContextErrorEventData eventData)
        => DetachPendingJournalEntries(eventData.Context);

    public override Task SaveChangesFailedAsync(
        DbContextErrorEventData eventData,
        CancellationToken cancellationToken = default)
    {
        DetachPendingJournalEntries(eventData.Context);
        return Task.CompletedTask;
    }

    private void Capture(DbContext context)
    {
        if (context == null || context.ChangeTracker.Entries<MuleLifecycleJournalEntry>().Any(x => x.State == EntityState.Added))
            return;

        var entries = new List<MuleLifecycleJournalEntry>();
        foreach (var action in context.ChangeTracker.Entries<DurableAction>().ToArray())
            CaptureAction(action, entries);
        foreach (var replay in context.ChangeTracker.Entries<MuleReplay>().ToArray())
            CaptureReplay(replay, entries);
        if (entries.Count > 0)
            context.Set<MuleLifecycleJournalEntry>().AddRange(entries);
    }

    private void CaptureAction(EntityEntry<DurableAction> entry, ICollection<MuleLifecycleJournalEntry> events)
    {
        var action = entry.Entity;
        if (entry.State == EntityState.Added)
        {
            events.Add(Create(MuleLifecycleEventKind.ActionCreated, action, action.CreatedOnUtc,
                new { action.PayloadType, action.Metadata }));
            return;
        }
        if (entry.State != EntityState.Modified)
            return;

        var previous = entry.Property(x => x.Status).OriginalValue;
        var current = action.Status;
        if (previous == current)
            return;

        switch (current)
        {
            case DurableActionStatus.Locked:
                var started = action.LockedOnUtc ?? action.StartedOnUtc ?? DateTimeOffset.UtcNow;
                events.Add(Create(MuleLifecycleEventKind.ExecutionStarted, action, started));
                events.Add(Create(MuleLifecycleEventKind.AttemptStarted, action, started, new { Attempt = action.Attempts + 1 }));
                break;
            case DurableActionStatus.Pending when previous == DurableActionStatus.Locked:
                var failed = action.NextAttemptOnUtc ?? DateTimeOffset.UtcNow;
                events.Add(Create(MuleLifecycleEventKind.AttemptFailed, action, failed,
                    new { Error = action.LastError, action.NextAttemptOnUtc }));
                events.Add(Create(MuleLifecycleEventKind.RetryScheduled, action, failed,
                    new { action.NextAttemptOnUtc }));
                break;
            case DurableActionStatus.Completed:
                events.Add(Create(MuleLifecycleEventKind.ActionCompleted, action,
                    action.CompletedOnUtc ?? action.TerminalOnUtc ?? DateTimeOffset.UtcNow));
                break;
            case DurableActionStatus.Failed:
                events.Add(Create(MuleLifecycleEventKind.RetriesExhausted, action,
                    action.TerminalOnUtc ?? DateTimeOffset.UtcNow, new { Error = action.LastError }));
                break;
            case DurableActionStatus.Cancelled:
                events.Add(Create(MuleLifecycleEventKind.ActionCancelled, action,
                    action.CancelledOnUtc ?? action.TerminalOnUtc ?? DateTimeOffset.UtcNow));
                break;
        }
    }

    private void CaptureReplay(EntityEntry<MuleReplay> entry, ICollection<MuleLifecycleJournalEntry> events)
    {
        var replay = entry.Entity;
        if (entry.State == EntityState.Added)
        {
            events.Add(Create(
                MuleLifecycleEventKind.ReplayAccepted,
                replay.SourceActionId,
                replay.ActionKey,
                replay.Lane,
                replay.CorrelationId,
                replay.RequestedOnUtc,
                new
                {
                    replay.RequestId,
                    replay.SourceActionId,
                    replay.ReplayActionId,
                    replay.ReplayRootActionId,
                    replay.ReplaySequence,
                    Outcome = MuleReplayOutcome.Scheduled
                }));
            return;
        }
        if (entry.State == EntityState.Modified
            && entry.Property(x => x.Status).OriginalValue != MuleReplayStatus.Cancelled
            && replay.Status == MuleReplayStatus.Cancelled)
        {
            events.Add(Create(
                MuleLifecycleEventKind.ActionCancelled,
                replay.ReplayActionId,
                replay.ActionKey,
                replay.Lane,
                replay.CorrelationId,
                replay.CancelledOnUtc ?? DateTimeOffset.UtcNow));
        }
    }

    private MuleLifecycleJournalEntry Create(
        MuleLifecycleEventKind kind,
        DurableAction action,
        DateTimeOffset occurredOnUtc,
        object payload = null)
        => Create(kind, action.Id, action.Key, action.Lane, action.CorrelationId, occurredOnUtc, payload, action.Metadata);

    private MuleLifecycleJournalEntry Create(
        MuleLifecycleEventKind kind,
        Ulid actionId,
        ActionKey actionKey,
        string lane,
        string correlationId,
        DateTimeOffset occurredOnUtc,
        object payload = null,
        string metadata = null)
        => new()
        {
            EventId = Ulid.NewUlid(),
            Sequence = ControlPlaneSequence.Next(),
            ServiceId = _identity.ServiceId.Value,
            Environment = _identity.Environment.Value,
            InstanceId = _identity.InstanceId.Value,
            ApplicationVersion = _identity.ApplicationVersion,
            Kind = kind,
            ActionId = actionId,
            ActionKey = actionKey.Value,
            Lane = lane,
            CorrelationId = correlationId,
            OccurredOnUtc = occurredOnUtc,
            Payload = payload == null ? Array.Empty<byte>() : JsonSerializer.SerializeToUtf8Bytes(payload, payload.GetType(), Json),
            Metadata = NormalizeMetadata(metadata)
        };

    private static string NormalizeMetadata(string metadata)
    {
        if (string.IsNullOrWhiteSpace(metadata)) return "{}";
        try
        {
            return JsonSerializer.Serialize(JsonSerializer.Deserialize<Dictionary<string, string>>(metadata, Json), Json);
        }
        catch (JsonException)
        {
            return "{}";
        }
    }

    private static void DetachPendingJournalEntries(DbContext context)
    {
        if (context == null) return;
        foreach (var entry in context.ChangeTracker.Entries<MuleLifecycleJournalEntry>().Where(x => x.State == EntityState.Added))
            entry.State = EntityState.Detached;
    }
}
