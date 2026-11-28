namespace Mule.ExecutionPlans.ControlPlane.Web;

internal static class ExecutionPlansTimeRange
{
    public static DateTimeOffset GetSinceUtc(int days, int? hours, TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(timeProvider);
        var now = timeProvider.GetUtcNow();
        return hours is > 0
            ? now.AddHours(-Math.Clamp(hours.Value, 1, 24 * 120))
            : now.AddDays(-Math.Clamp(days, 1, 120));
    }
}
