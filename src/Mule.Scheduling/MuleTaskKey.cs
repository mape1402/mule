namespace Mule.Scheduling;

using System.Text.RegularExpressions;

public readonly struct MuleTaskKey : IEquatable<MuleTaskKey>
{
    private static readonly Regex ValidValue = new("^[a-zA-Z0-9][a-zA-Z0-9._:-]*$", RegexOptions.Compiled);

    public MuleTaskKey(string value)
    {
        if (string.IsNullOrWhiteSpace(value))
            throw new ArgumentException("Task key cannot be null, empty, or whitespace.", nameof(value));
        if (!ValidValue.IsMatch(value))
            throw new ArgumentException("Task key can only contain letters, numbers, dots, underscores, colons, and hyphens.", nameof(value));
        Value = value;
    }

    public string Value { get; }

    public static MuleTaskKey From(string value) => new(value);

    public bool Equals(MuleTaskKey other) => string.Equals(Value, other.Value, StringComparison.Ordinal);

    public override bool Equals(object obj) => obj is MuleTaskKey other && Equals(other);

    public override int GetHashCode() => StringComparer.Ordinal.GetHashCode(Value ?? string.Empty);

    public override string ToString() => Value;

    public static bool operator ==(MuleTaskKey left, MuleTaskKey right) => left.Equals(right);

    public static bool operator !=(MuleTaskKey left, MuleTaskKey right) => !left.Equals(right);
}
