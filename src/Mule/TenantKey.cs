namespace Mule;

using System.Text.RegularExpressions;

public readonly struct TenantKey : IEquatable<TenantKey>
{
    private static readonly Regex ValidKey = new("^[a-zA-Z0-9][a-zA-Z0-9._:-]*$", RegexOptions.Compiled);

    public TenantKey(string value)
    {
        if (string.IsNullOrWhiteSpace(value))
            throw new ArgumentException("Tenant key cannot be null, empty, or whitespace.", nameof(value));
        if (value.Length > 128)
            throw new ArgumentException("Tenant key cannot exceed 128 characters.", nameof(value));
        if (!ValidKey.IsMatch(value))
            throw new ArgumentException("Tenant key can only contain letters, numbers, dots, underscores, colons, and hyphens.", nameof(value));
        Value = value;
    }

    public string Value { get; }

    public static TenantKey From(string value) => new(value);

    public bool Equals(TenantKey other) => string.Equals(Value, other.Value, StringComparison.Ordinal);

    public override bool Equals(object obj) => obj is TenantKey other && Equals(other);

    public override int GetHashCode() => StringComparer.Ordinal.GetHashCode(Value ?? string.Empty);

    public override string ToString() => Value;

    public static bool operator ==(TenantKey left, TenantKey right) => left.Equals(right);

    public static bool operator !=(TenantKey left, TenantKey right) => !left.Equals(right);
}
