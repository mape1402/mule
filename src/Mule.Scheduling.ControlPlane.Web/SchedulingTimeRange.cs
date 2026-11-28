namespace Mule.Scheduling.ControlPlane.Web;

internal static class SchedulingTimeRange
{
    internal const int DefaultDays = 7;
    private static readonly HashSet<int> SupportedDays = [1, 7, 30, 90, 120];
    private static readonly HashSet<int> SupportedHours = [1, 3, 6];

    internal static int Normalize(int days) => SupportedDays.Contains(days) ? days : DefaultDays;

    internal static int? NormalizeHours(int? hours)
        => hours is { } value && SupportedHours.Contains(value) ? value : null;

    internal static DateTimeOffset GetSinceUtc(int days, TimeProvider timeProvider)
        => GetSinceUtc(days, null, timeProvider);

    internal static DateTimeOffset GetSinceUtc(int days, int? hours, TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(timeProvider);
        var now = timeProvider.GetUtcNow();
        return NormalizeHours(hours) is { } normalizedHours
            ? now.AddHours(-normalizedHours)
            : now.AddDays(-Normalize(days));
    }
}
