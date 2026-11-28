namespace Mule.ExecutionPlans;

using System.Text.RegularExpressions;

public readonly struct ExecutionPlanKey : IEquatable<ExecutionPlanKey>
{
    private static readonly Regex ValidKey = new("^[a-zA-Z0-9][a-zA-Z0-9._:-]*$", RegexOptions.Compiled);
    private readonly int _hashCode;

    public ExecutionPlanKey(string value)
    {
        if (string.IsNullOrWhiteSpace(value))
            throw new ArgumentException("Execution plan key cannot be null, empty, or whitespace.", nameof(value));
        if (value.Length > 256)
            throw new ArgumentException("Execution plan key cannot exceed 256 characters.", nameof(value));
        if (!ValidKey.IsMatch(value))
            throw new ArgumentException("Execution plan key contains unsupported characters.", nameof(value));
        Value = value;
        _hashCode = StringComparer.Ordinal.GetHashCode(value);
    }

    public string Value { get; }
    public static ExecutionPlanKey From(string value) => new(value);
    public bool Equals(ExecutionPlanKey other) => string.Equals(Value, other.Value, StringComparison.Ordinal);
    public override bool Equals(object obj) => obj is ExecutionPlanKey other && Equals(other);
    public override int GetHashCode() => _hashCode;
    public override string ToString() => Value;
    public static bool operator ==(ExecutionPlanKey left, ExecutionPlanKey right) => left.Equals(right);
    public static bool operator !=(ExecutionPlanKey left, ExecutionPlanKey right) => !left.Equals(right);
}

public readonly struct ExecutionPlanStepKey : IEquatable<ExecutionPlanStepKey>
{
    private static readonly Regex ValidKey = new("^[a-zA-Z0-9][a-zA-Z0-9._:-]*$", RegexOptions.Compiled);
    private readonly int _hashCode;

    public ExecutionPlanStepKey(string value)
    {
        if (string.IsNullOrWhiteSpace(value))
            throw new ArgumentException("Execution plan step key cannot be null, empty, or whitespace.", nameof(value));
        if (value.Length > 128)
            throw new ArgumentException("Execution plan step key cannot exceed 128 characters.", nameof(value));
        if (!ValidKey.IsMatch(value))
            throw new ArgumentException("Execution plan step key contains unsupported characters.", nameof(value));
        Value = value;
        _hashCode = StringComparer.Ordinal.GetHashCode(value);
    }

    public string Value { get; }
    public static ExecutionPlanStepKey From(string value) => new(value);
    public bool Equals(ExecutionPlanStepKey other) => string.Equals(Value, other.Value, StringComparison.Ordinal);
    public override bool Equals(object obj) => obj is ExecutionPlanStepKey other && Equals(other);
    public override int GetHashCode() => _hashCode;
    public override string ToString() => Value;
    public static bool operator ==(ExecutionPlanStepKey left, ExecutionPlanStepKey right) => left.Equals(right);
    public static bool operator !=(ExecutionPlanStepKey left, ExecutionPlanStepKey right) => !left.Equals(right);
}
