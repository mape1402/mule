namespace Mule.ExecutionPlans;

public sealed class MuleExecutionPlanBuilder
{
    private readonly List<MuleExecutionPlanStepDefinition> _steps = [];

    public MuleExecutionPlanBuilder Step<TPayload>(
        ExecutionPlanStepKey stepKey,
        ActionKey actionKey,
        TPayload payload,
        params ExecutionPlanStepKey[] dependsOn)
        => Step(stepKey, actionKey, payload, null, dependsOn);

    public MuleExecutionPlanBuilder Step<TPayload>(
        ExecutionPlanStepKey stepKey,
        ActionKey actionKey,
        TPayload payload,
        Action<MuleExecutionPlanStepOptions> configure,
        params ExecutionPlanStepKey[] dependsOn)
    {
        if (string.IsNullOrWhiteSpace(stepKey.Value)) throw new ArgumentException("A step key is required.", nameof(stepKey));
        if (string.IsNullOrWhiteSpace(actionKey.Value)) throw new ArgumentException("An action key is required.", nameof(actionKey));
        ArgumentNullException.ThrowIfNull(payload);
        var options = new MuleExecutionPlanStepOptions();
        configure?.Invoke(options);
        if (options.PayloadVersion < 0) throw new ArgumentOutOfRangeException(nameof(configure), "Payload version cannot be negative.");
        _steps.Add(new(stepKey, actionKey, payload, options, dependsOn?.ToArray() ?? []));
        return this;
    }

    internal IReadOnlyCollection<MuleExecutionPlanStepDefinition> Build()
    {
        if (_steps.Count == 0) throw new InvalidOperationException("An execution plan requires at least one step.");
        var keys = new HashSet<ExecutionPlanStepKey>();
        foreach (var step in _steps)
            if (!keys.Add(step.Key)) throw new InvalidOperationException($"Execution plan step '{step.Key}' is duplicated.");
        foreach (var step in _steps)
            foreach (var dependency in step.DependsOn)
                if (!keys.Contains(dependency)) throw new InvalidOperationException(
                    $"Execution plan step '{step.Key}' depends on unknown step '{dependency}'.");
        EnsureAcyclic(_steps);
        return _steps.ToArray();
    }

    private static void EnsureAcyclic(IReadOnlyCollection<MuleExecutionPlanStepDefinition> steps)
    {
        var dependencies = steps.ToDictionary(x => x.Key, x => x.DependsOn);
        var visiting = new HashSet<ExecutionPlanStepKey>();
        var visited = new HashSet<ExecutionPlanStepKey>();
        foreach (var step in steps)
            Visit(step.Key, dependencies, visiting, visited);
    }

    private static void Visit(
        ExecutionPlanStepKey key,
        IReadOnlyDictionary<ExecutionPlanStepKey, IReadOnlyCollection<ExecutionPlanStepKey>> dependencies,
        ISet<ExecutionPlanStepKey> visiting,
        ISet<ExecutionPlanStepKey> visited)
    {
        if (visited.Contains(key)) return;
        if (!visiting.Add(key)) throw new InvalidOperationException("Execution plan dependencies must be acyclic.");
        foreach (var dependency in dependencies[key]) Visit(dependency, dependencies, visiting, visited);
        visiting.Remove(key);
        visited.Add(key);
    }
}

internal sealed record MuleExecutionPlanStepDefinition(
    ExecutionPlanStepKey Key,
    ActionKey ActionKey,
    object Payload,
    MuleExecutionPlanStepOptions Options,
    IReadOnlyCollection<ExecutionPlanStepKey> DependsOn);
