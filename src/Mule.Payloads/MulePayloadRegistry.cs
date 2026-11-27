namespace Mule.Payloads;

using System.Text.Json.Nodes;

internal sealed class MulePayloadRegistry
{
    private readonly Dictionary<ActionKey, MulePayloadSchema> _schemas = new();

    public int ExternalizationThresholdBytes { get; set; }

    public void Add(MulePayloadSchema schema)
    {
        if (!_schemas.TryAdd(schema.ActionKey, schema))
            throw new InvalidOperationException($"Payload schema '{schema.ActionKey}' is already registered.");
    }

    public bool TryGet(ActionKey actionKey, out MulePayloadSchema schema)
        => _schemas.TryGetValue(actionKey, out schema);
}

internal sealed record MulePayloadSchema(
    ActionKey ActionKey,
    Type PayloadType,
    string Contract,
    int CurrentVersion,
    IReadOnlyDictionary<int, Func<JsonNode, JsonNode>> Upcasters);
