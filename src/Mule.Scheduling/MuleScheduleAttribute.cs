namespace Mule.Scheduling;

[AttributeUsage(AttributeTargets.Class, AllowMultiple = false, Inherited = false)]
public sealed class MuleScheduleAttribute : Attribute
{
    public MuleScheduleAttribute(string cron) => Cron = cron;

    public string Cron { get; }

    public MuleCronFormat CronFormat { get; set; }

    public string TimeZone { get; set; } = "UTC";

    public string Lane { get; set; } = MuleSettings.DefaultLane;

    public MuleMisfirePolicy Misfire { get; set; } = MuleMisfirePolicy.RunOnce;

    public MuleOverlapPolicy Overlap { get; set; } = MuleOverlapPolicy.Queue;

    public bool Enabled { get; set; } = true;
}
