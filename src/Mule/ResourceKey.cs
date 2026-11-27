namespace Mule;

using System.Text.RegularExpressions;

public readonly struct ResourceKey : IEquatable<ResourceKey>
{
    private static readonly Regex ValidKey = new("^[a-zA-Z0-9][a-zA-Z0-9._:-]*$", RegexOptions.Compiled);

    public ResourceKey(string value)
    {
        if (string.IsNullOrWhiteSpace(value))
            throw new ArgumentException("Resource key cannot be null, empty, or whitespace.", nameof(value));
        if (value.Length > 128)
            throw new ArgumentException("Resource key cannot exceed 128 characters.", nameof(value));
        if (!ValidKey.IsMatch(value))
            throw new ArgumentException("Resource key can only contain letters, numbers, dots, underscores, colons, and hyphens.", nameof(value));
        Value = value;
    }

    public string Value { get; }

    public static ResourceKey From(string value) => new(value);

    public bool Equals(ResourceKey other) => string.Equals(Value, other.Value, StringComparison.Ordinal);

    public override bool Equals(object obj) => obj is ResourceKey other && Equals(other);

    public override int GetHashCode() => StringComparer.Ordinal.GetHashCode(Value ?? string.Empty);

    public override string ToString() => Value;

    public static bool operator ==(ResourceKey left, ResourceKey right) => left.Equals(right);

    public static bool operator !=(ResourceKey left, ResourceKey right) => !left.Equals(right);
}
