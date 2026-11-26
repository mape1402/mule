namespace Mule.ControlPlane.Agent;

using System.Text.Json;
using Microsoft.Extensions.Options;

internal sealed class ControlPlaneCommandReceiptStore
{
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly Dictionary<Ulid, ControlPlaneCommandResult> _results = new();
    private readonly string _path;
    private bool _loaded;

    public ControlPlaneCommandReceiptStore(IOptions<MuleControlPlaneAgentOptions> options)
    {
        var journal = options?.Value.JournalPath;
        _path = (string.IsNullOrWhiteSpace(journal)
            ? Path.Combine(AppContext.BaseDirectory, ".mule", "control-plane", "events.jsonl")
            : Path.GetFullPath(journal)) + ".commands";
    }

    public async ValueTask<ControlPlaneCommandResult> FindAsync(Ulid commandId, CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken);
        try
        {
            await LoadAsync(cancellationToken);
            return _results.GetValueOrDefault(commandId);
        }
        finally { _gate.Release(); }
    }

    public async ValueTask SaveAsync(ControlPlaneCommandResult result, CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken);
        try
        {
            await LoadAsync(cancellationToken);
            _results[result.CommandId] = result;
            Directory.CreateDirectory(Path.GetDirectoryName(_path)!);
            await File.AppendAllTextAsync(_path, JsonSerializer.Serialize(result) + Environment.NewLine, cancellationToken);
        }
        finally { _gate.Release(); }
    }

    private async ValueTask LoadAsync(CancellationToken cancellationToken)
    {
        if (_loaded) return;
        _loaded = true;
        if (!File.Exists(_path)) return;
        foreach (var line in await File.ReadAllLinesAsync(_path, cancellationToken))
        {
            if (string.IsNullOrWhiteSpace(line)) continue;
            var result = JsonSerializer.Deserialize<ControlPlaneCommandResult>(line);
            if (result != null) _results[result.CommandId] = result;
        }
    }
}
