namespace Mule.ControlPlane;

public interface IControlPlaneId
{
    string Value { get; }
}

public readonly record struct ServiceId : IControlPlaneId
{
    public ServiceId(string value) => Value = ControlPlaneId.Normalize(value, nameof(ServiceId));
    public string Value { get; }
    public override string ToString() => Value ?? string.Empty;
    public static ServiceId From(string value) => new(value);
}

public readonly record struct InstanceId : IControlPlaneId
{
    public InstanceId(string value) => Value = ControlPlaneId.Normalize(value, nameof(InstanceId));
    public string Value { get; }
    public override string ToString() => Value ?? string.Empty;
    public static InstanceId From(string value) => new(value);
}

public readonly record struct EnvironmentId : IControlPlaneId
{
    public EnvironmentId(string value) => Value = ControlPlaneId.Normalize(value, nameof(EnvironmentId));
    public string Value { get; }
    public override string ToString() => Value ?? string.Empty;
    public static EnvironmentId From(string value) => new(value);
}

public readonly record struct ContractType : IControlPlaneId
{
    public ContractType(string value) => Value = ControlPlaneId.Normalize(value, nameof(ContractType));
    public string Value { get; }
    public override string ToString() => Value ?? string.Empty;
    public static ContractType From(string value) => new(value);
}

internal static class ControlPlaneId
{
    public static string Normalize(string value, string name)
    {
        if (string.IsNullOrWhiteSpace(value))
            throw new ArgumentException($"{name} cannot be empty.", nameof(value));

        var normalized = value.Trim();
        if (normalized.Length > 256)
            throw new ArgumentOutOfRangeException(nameof(value), $"{name} cannot exceed 256 characters.");

        return normalized;
    }
}
