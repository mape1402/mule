namespace Mule;

using System.Diagnostics;
using System.Text.Json;

internal static class MuleTraceContext
{
    private const string TraceParentKey = "traceparent";
    private const string TraceStateKey = "tracestate";

    public static IReadOnlyDictionary<string, string> Capture(
        IDictionary<string, string> source,
        ActivityContext? configuredContext)
    {
        var metadata = source == null
            ? new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            : new Dictionary<string, string>(source, StringComparer.OrdinalIgnoreCase);
        var context = configuredContext ?? Activity.Current?.Context;
        if (context is not { } value || value.TraceId == default || value.SpanId == default)
            return metadata;

        metadata[TraceParentKey] = $"00-{value.TraceId.ToHexString()}-{value.SpanId.ToHexString()}-{(byte)value.TraceFlags:x2}";
        if (string.IsNullOrWhiteSpace(value.TraceState))
            metadata.Remove(TraceStateKey);
        else
            metadata[TraceStateKey] = value.TraceState;
        return metadata;
    }

    public static IReadOnlyDictionary<string, string> Deserialize(string value)
    {
        if (string.IsNullOrWhiteSpace(value))
            return new Dictionary<string, string>();

        try
        {
            return JsonSerializer.Deserialize<Dictionary<string, string>>(value)
                ?? new Dictionary<string, string>();
        }
        catch (JsonException)
        {
            return new Dictionary<string, string>();
        }
    }

    public static ActivityContext? Read(IReadOnlyDictionary<string, string> metadata)
    {
        if (metadata == null)
            return null;

        var traceParent = Value(metadata, TraceParentKey);
        if (string.IsNullOrWhiteSpace(traceParent))
            return null;

        return ActivityContext.TryParse(traceParent, Value(metadata, TraceStateKey), true, out var context)
            ? context
            : null;
    }

    private static string Value(IReadOnlyDictionary<string, string> metadata, string key)
        => metadata.FirstOrDefault(item => string.Equals(item.Key, key, StringComparison.OrdinalIgnoreCase)).Value;
}
