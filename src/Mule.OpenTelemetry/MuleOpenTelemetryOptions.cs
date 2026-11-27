namespace Mule.OpenTelemetry;

public sealed class MuleOpenTelemetryOptions
{
    public string ActivitySourceName { get; set; } = MuleTelemetryNames.ActivitySource;

    public string MeterName { get; set; } = MuleTelemetryNames.Meter;

    public bool IncludeCorrelationId { get; set; } = true;

    public bool IncludeTenant { get; set; } = true;

    public bool IncludeResource { get; set; } = true;

    public bool RecordExceptionDetails { get; set; } = true;
}

public static class MuleTelemetryNames
{
    public const string ActivitySource = "Mule.DurableActions";
    public const string Meter = "Mule.DurableActions";
}
