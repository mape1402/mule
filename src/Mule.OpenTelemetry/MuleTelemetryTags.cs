namespace Mule.OpenTelemetry;

using System.Diagnostics;

internal static class MuleTelemetryTags
{
    public static TagList For(DurableAction action, MuleOpenTelemetryOptions options)
    {
        var tags = new TagList
        {
            { "messaging.system", "mule" },
            { "messaging.operation.type", "process" },
            { "mule.action.id", action.Id.ToString() },
            { "mule.action.key", action.Key.Value },
            { "mule.lane", string.IsNullOrWhiteSpace(action.Lane) ? MuleSettings.DefaultLane : action.Lane },
            { "mule.attempt", action.Attempts + 1 }
        };
        if (options.IncludeCorrelationId && !string.IsNullOrWhiteSpace(action.CorrelationId))
            tags.Add("mule.correlation_id", action.CorrelationId);
        if (options.IncludeTenant && action.Tenant is { } tenant)
            tags.Add("mule.tenant", tenant.Value);
        if (options.IncludeResource && action.Resource is { } resource)
            tags.Add("mule.resource", resource.Value);
        return tags;
    }

    public static TagList For(Mule.Lifecycle.MuleLifecycleEvent value)
    {
        var tags = new TagList
        {
            { "mule.action.key", value.ActionKey.Value },
            { "mule.lane", string.IsNullOrWhiteSpace(value.Lane) ? MuleSettings.DefaultLane : value.Lane }
        };
        return tags;
    }

    public static ActivityContext Parent(DurableAction action)
    {
        if (string.IsNullOrWhiteSpace(action.Metadata))
            return default;
        try
        {
            var metadata = System.Text.Json.JsonSerializer.Deserialize<Dictionary<string, string>>(action.Metadata);
            if (metadata == null) return default;
            var traceParent = Value(metadata, "traceparent");
            var traceState = Value(metadata, "tracestate");
            return ActivityContext.TryParse(traceParent, traceState, true, out var parent) ? parent : default;
        }
        catch (System.Text.Json.JsonException)
        {
            return default;
        }
    }

    private static string Value(IReadOnlyDictionary<string, string> metadata, string key)
        => metadata.FirstOrDefault(item => string.Equals(item.Key, key, StringComparison.OrdinalIgnoreCase)).Value;
}
