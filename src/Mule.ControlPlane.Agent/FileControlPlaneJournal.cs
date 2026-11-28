namespace Mule.ControlPlane.Agent;

using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.Extensions.Options;

public sealed class FileControlPlaneJournal : IControlPlaneJournal
{
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly List<ControlPlaneEventEnvelope> _entries = new();
    private readonly string _journalPath;
    private readonly string _checkpointPath;
    private readonly JsonSerializerOptions _json;
    private bool _loaded;
    private long _acknowledged;
    private long _nextSequence;

    public FileControlPlaneJournal(IOptions<MuleControlPlaneAgentOptions> options)
    {
        var configured = options?.Value ?? throw new ArgumentNullException(nameof(options));
        _journalPath = string.IsNullOrWhiteSpace(configured.JournalPath)
            ? Path.Combine(AppContext.BaseDirectory, ".mule", "control-plane", "events.jsonl")
            : Path.GetFullPath(configured.JournalPath);
        _checkpointPath = _journalPath + ".checkpoint";
        _json = new JsonSerializerOptions(JsonSerializerDefaults.Web);
        _json.Converters.Add(new JsonStringEnumConverter());
    }

    public async ValueTask<ControlPlaneEventEnvelope> AppendAsync(
        ControlPlaneEventEnvelope envelope,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        await _gate.WaitAsync(cancellationToken);
        ControlPlaneEventEnvelope persisted;
        try
        {
            await EnsureLoadedAsync(cancellationToken);
            persisted = envelope with { Sequence = ++_nextSequence };
            Directory.CreateDirectory(Path.GetDirectoryName(_journalPath)!);
            await using var stream = new FileStream(_journalPath, FileMode.Append, FileAccess.Write, FileShare.Read, 4096, FileOptions.Asynchronous);
            await JsonSerializer.SerializeAsync(stream, persisted, _json, cancellationToken);
            await stream.WriteAsync("\n"u8.ToArray(), cancellationToken);
            await stream.FlushAsync(cancellationToken);
            _entries.Add(persisted);
        }
        finally
        {
            _gate.Release();
        }

        return persisted;
    }

    public async ValueTask<IReadOnlyCollection<ControlPlaneEventEnvelope>> ReadPendingAsync(
        int batchSize,
        CancellationToken cancellationToken = default)
    {
        await _gate.WaitAsync(cancellationToken);
        try
        {
            await EnsureLoadedAsync(cancellationToken);
            return _entries.Where(x => x.Sequence > _acknowledged)
                .OrderBy(x => x.Sequence)
                .Take(Math.Max(1, batchSize))
                .ToArray();
        }
        finally
        {
            _gate.Release();
        }
    }

    public async ValueTask AcknowledgeAsync(ControlPlaneEventAck acknowledgement, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(acknowledgement);
        await _gate.WaitAsync(cancellationToken);
        try
        {
            await EnsureLoadedAsync(cancellationToken);
            var confirmedIds = acknowledgement.AcceptedEventIds
                .Concat(acknowledgement.RejectedEventIds)
                .ToHashSet();
            var confirmedSequence = _entries
                .Where(x => confirmedIds.Contains(x.EventId))
                .Select(x => x.Sequence)
                .DefaultIfEmpty(0)
                .Max();
            var acknowledged = Math.Max(acknowledgement.ContiguousSequence, confirmedSequence);
            if (acknowledged <= _acknowledged)
                return;
            _acknowledged = Math.Min(acknowledged, _nextSequence);
            Directory.CreateDirectory(Path.GetDirectoryName(_checkpointPath)!);
            var temporary = _checkpointPath + ".tmp";
            await File.WriteAllTextAsync(temporary, _acknowledged.ToString(System.Globalization.CultureInfo.InvariantCulture), cancellationToken);
            File.Move(temporary, _checkpointPath, true);
            if (_acknowledged >= 1000 && _entries.Count(x => x.Sequence <= _acknowledged) >= 1000)
                await CompactAsync(cancellationToken);
        }
        finally
        {
            _gate.Release();
        }
    }

    public async ValueTask<ControlPlaneJournalState> GetStateAsync(CancellationToken cancellationToken = default)
    {
        await _gate.WaitAsync(cancellationToken);
        try
        {
            await EnsureLoadedAsync(cancellationToken);
            var pending = _entries.Where(x => x.Sequence > _acknowledged).ToArray();
            return new ControlPlaneJournalState(
                _acknowledged,
                pending.Length,
                pending.OrderBy(x => x.OccurredOnUtc).FirstOrDefault()?.OccurredOnUtc);
        }
        finally
        {
            _gate.Release();
        }
    }

    private async ValueTask EnsureLoadedAsync(CancellationToken cancellationToken)
    {
        if (_loaded) return;
        _loaded = true;
        if (File.Exists(_checkpointPath)
            && long.TryParse(await File.ReadAllTextAsync(_checkpointPath, cancellationToken), out var checkpoint))
            _acknowledged = checkpoint;
        if (!File.Exists(_journalPath)) return;

        using var stream = new FileStream(_journalPath, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
        using var reader = new StreamReader(stream);
        while (await reader.ReadLineAsync(cancellationToken) is { } line)
        {
            if (string.IsNullOrWhiteSpace(line)) continue;
            var envelope = JsonSerializer.Deserialize<ControlPlaneEventEnvelope>(line, _json);
            if (envelope == null) continue;
            _entries.Add(envelope);
            _nextSequence = Math.Max(_nextSequence, envelope.Sequence);
        }
    }

    private async ValueTask CompactAsync(CancellationToken cancellationToken)
    {
        var pending = _entries.Where(x => x.Sequence > _acknowledged).ToArray();
        var temporary = _journalPath + ".compact";
        await using (var stream = new FileStream(temporary, FileMode.Create, FileAccess.Write, FileShare.None, 4096, FileOptions.Asynchronous))
        {
            foreach (var envelope in pending)
            {
                await JsonSerializer.SerializeAsync(stream, envelope, _json, cancellationToken);
                await stream.WriteAsync("\n"u8.ToArray(), cancellationToken);
            }
        }
        File.Move(temporary, _journalPath, true);
        _entries.RemoveAll(x => x.Sequence <= _acknowledged);
    }
}
