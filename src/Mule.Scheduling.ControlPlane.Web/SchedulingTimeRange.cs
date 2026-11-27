namespace Mule.Scheduling.ControlPlane.Web;

internal static class SchedulingTimeRange
{
    internal const int DefaultDays = 7;
    private static readonly HashSet<int> SupportedDays = [1, 7, 30, 90, 120];

    internal static int Normalize(int days) => SupportedDays.Contains(days) ? days : DefaultDays;

    internal static DateTimeOffset GetSinceUtc(int days, TimeProvider timeProvider)
        => timeProvider.GetUtcNow().AddDays(-Normalize(days));
}
