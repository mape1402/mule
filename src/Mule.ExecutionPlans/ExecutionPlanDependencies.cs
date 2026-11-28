namespace Mule.ExecutionPlans;

using System.Text.Json;

internal static class ExecutionPlanDependencies
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    public static string Serialize(IEnumerable<ExecutionPlanStepKey> keys)
        => JsonSerializer.Serialize(keys.Select(x => x.Value).ToArray(), Json);

    public static IReadOnlyCollection<ExecutionPlanStepKey> Deserialize(string value)
        => string.IsNullOrWhiteSpace(value)
            ? Array.Empty<ExecutionPlanStepKey>()
            : (JsonSerializer.Deserialize<string[]>(value, Json) ?? [])
                .Select(ExecutionPlanStepKey.From)
                .ToArray();
}
