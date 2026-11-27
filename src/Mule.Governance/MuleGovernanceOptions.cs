namespace Mule.Governance;

public sealed class MuleGovernanceOptions
{
    internal Dictionary<ActionKey, MuleGovernancePolicy> Actions { get; } = new();
    internal Dictionary<TenantKey, MuleGovernancePolicy> Tenants { get; } = new();
    internal Dictionary<ResourceKey, MuleGovernancePolicy> Resources { get; } = new();
    internal Dictionary<string, MuleGovernancePolicy> Lanes { get; } = new(StringComparer.OrdinalIgnoreCase);

    public MuleGovernancePolicy Default { get; } = new();

    public MuleGovernanceOptions ConfigureDefault(Action<MuleGovernancePolicy> configure)
        => Configure(Default, configure);

    public MuleGovernanceOptions ForAction(ActionKey key, Action<MuleGovernancePolicy> configure)
        => Configure(GetOrAdd(Actions, key), configure);

    public MuleGovernanceOptions ForTenant(TenantKey key, Action<MuleGovernancePolicy> configure)
        => Configure(GetOrAdd(Tenants, key), configure);

    public MuleGovernanceOptions ForResource(ResourceKey key, Action<MuleGovernancePolicy> configure)
        => Configure(GetOrAdd(Resources, key), configure);

    public MuleGovernanceOptions ForLane(string lane, Action<MuleGovernancePolicy> configure)
    {
        if (string.IsNullOrWhiteSpace(lane))
            throw new ArgumentException("Lane cannot be null, empty, or whitespace.", nameof(lane));
        return Configure(GetOrAdd(Lanes, lane), configure);
    }

    internal IReadOnlyCollection<(string Key, MuleGovernancePolicy Policy)> Resolve(DurableAction action)
    {
        var policies = new List<(string, MuleGovernancePolicy)>();
        Add(policies, "default", Default);
        if (Lanes.TryGetValue(NormalizeLane(action.Lane), out var lane)) Add(policies, $"lane:{NormalizeLane(action.Lane)}", lane);
        if (Actions.TryGetValue(action.Key, out var actionPolicy)) Add(policies, $"action:{action.Key.Value}", actionPolicy);
        if (action.Tenant is { } tenant && Tenants.TryGetValue(tenant, out var tenantPolicy)) Add(policies, $"tenant:{tenant.Value}", tenantPolicy);
        if (action.Resource is { } resource && Resources.TryGetValue(resource, out var resourcePolicy)) Add(policies, $"resource:{resource.Value}", resourcePolicy);
        return policies.OrderBy(x => x.Item1, StringComparer.Ordinal).ToArray();
    }

    internal IEnumerable<(string Key, MuleGovernancePolicy Policy)> All()
    {
        yield return ("default", Default);
        foreach (var item in Lanes) yield return ($"lane:{item.Key}", item.Value);
        foreach (var item in Actions) yield return ($"action:{item.Key.Value}", item.Value);
        foreach (var item in Tenants) yield return ($"tenant:{item.Key.Value}", item.Value);
        foreach (var item in Resources) yield return ($"resource:{item.Key.Value}", item.Value);
    }

    internal IEnumerable<(string Key, MuleGovernancePolicy Policy)> Configured()
        => All().Where(item => IsEnabled(item.Policy));

    private static void Add(
        ICollection<(string, MuleGovernancePolicy)> target,
        string key,
        MuleGovernancePolicy policy)
    {
        if (IsEnabled(policy)) target.Add((key, policy));
    }

    private static bool IsEnabled(MuleGovernancePolicy policy)
        => policy.MaxConcurrency > 0
           || policy.AdaptiveConcurrency
           || policy.RequestsPerSecond > 0
           || policy.CircuitFailureThreshold > 0;

    private static TPolicy GetOrAdd<TKey, TPolicy>(IDictionary<TKey, TPolicy> values, TKey key)
        where TPolicy : new()
    {
        if (!values.TryGetValue(key, out var policy))
        {
            policy = new TPolicy();
            values[key] = policy;
        }
        return policy;
    }

    private MuleGovernanceOptions Configure(
        MuleGovernancePolicy policy,
        Action<MuleGovernancePolicy> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        configure(policy);
        return this;
    }

    private static string NormalizeLane(string lane)
        => string.IsNullOrWhiteSpace(lane) ? MuleSettings.DefaultLane : lane;
}
