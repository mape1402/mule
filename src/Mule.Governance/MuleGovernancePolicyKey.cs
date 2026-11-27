namespace Mule.Governance;

public readonly struct MuleGovernancePolicyKey : IEquatable<MuleGovernancePolicyKey>
{
    private MuleGovernancePolicyKey(string value) => Value = value;

    public string Value { get; }

    public static MuleGovernancePolicyKey Default => new("default");

    public static MuleGovernancePolicyKey ForLane(string lane)
    {
        if (string.IsNullOrWhiteSpace(lane)) throw new ArgumentException("Lane is required.", nameof(lane));
        return new($"lane:{lane}");
    }

    public static MuleGovernancePolicyKey ForAction(ActionKey key)
        => new($"action:{Require(key.Value, nameof(key))}");

    public static MuleGovernancePolicyKey ForTenant(TenantKey key)
        => new($"tenant:{Require(key.Value, nameof(key))}");

    public static MuleGovernancePolicyKey ForResource(ResourceKey key)
        => new($"resource:{Require(key.Value, nameof(key))}");

    public static MuleGovernancePolicyKey Parse(string value)
        => new(Require(value, nameof(value)));

    public bool Equals(MuleGovernancePolicyKey other)
        => string.Equals(Value, other.Value, StringComparison.Ordinal);

    public override bool Equals(object obj) => obj is MuleGovernancePolicyKey other && Equals(other);

    public override int GetHashCode() => StringComparer.Ordinal.GetHashCode(Value ?? string.Empty);

    public override string ToString() => Value;

    public static bool operator ==(MuleGovernancePolicyKey left, MuleGovernancePolicyKey right) => left.Equals(right);

    public static bool operator !=(MuleGovernancePolicyKey left, MuleGovernancePolicyKey right) => !left.Equals(right);

    private static string Require(string value, string parameter)
        => string.IsNullOrWhiteSpace(value)
            ? throw new ArgumentException("Governance policy key is required.", parameter)
            : value;
}
